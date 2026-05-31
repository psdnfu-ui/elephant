//! `elephant sql --tui` 交互界面。

mod commands;
mod functions;
mod help;
mod history;
mod sink;
mod sql_reference;

use std::io;
use std::path::PathBuf;
use std::sync::mpsc::{self, Receiver};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crossterm::event::{
    self, DisableMouseCapture, EnableMouseCapture, Event, KeyCode, KeyEvent, KeyModifiers,
    MouseEvent, MouseEventKind,
};
use crossterm::terminal::{
    disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen,
};
use crossterm::ExecutableCommand;
use elephant_common::error::PipelineError;
use elephant_session::{ElephantSession, LogSink, SqlResult};
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Paragraph, Scrollbar, ScrollbarOrientation, ScrollbarState, Wrap};
use ratatui::{Frame, Terminal};
use tui_textarea::TextArea;

use crate::sql_cmd::format_sql_result;
use commands::{is_execute_key, parse_meta_command, run_meta};
use history::CommandHistory;
use sink::ChannelLogSink;

const MAX_OUTPUT_LINES: usize = 5000;
const POLL_MS: u64 = 50;
const INPUT_PLACEHOLDER: &str = "请输入 Elephant SQL";
const INPUT_TITLE: &str = " SQL (F5 执行, Enter 换行) ";
const WELCOME: &str = "Elephant SQL TUI — F5 执行 | ↑/↓ 历史 | Alt+↑↓ 滚动 | help / show tables / show function | Ctrl+L 清屏 | q 退出";
const INPUT_MIN_HEIGHT: u16 = 3;
const INPUT_MAX_HEIGHT_RATIO: f32 = 0.30;

pub enum TuiEvent {
    Log { line: String },
    Progress { stage: String },
}

enum WorkerMsg {
    Ok(SqlResult),
    Err(PipelineError),
}

enum StatusState {
    Idle,
    Running { stage: String, started: Instant },
    Done { elapsed: Duration },
    Error { msg: String },
}

struct App {
    output_lines: Vec<String>,
    output_scroll: usize,
    output_follow: bool,
    output_viewport: usize,
    textarea: TextArea<'static>,
    history: CommandHistory,
    running: bool,
    status: StatusState,
    workspace: PathBuf,
    log_rx: Receiver<TuiEvent>,
    worker_rx: Option<Receiver<WorkerMsg>>,
}

struct TerminalGuard;

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        let _ = disable_raw_mode();
        let _ = io::stdout().execute(DisableMouseCapture);
        let _ = io::stdout().execute(LeaveAlternateScreen);
        let _ = io::stdout().execute(crossterm::cursor::Show);
    }
}

pub fn run(workspace: PathBuf) {
    if let Err(e) = run_inner(workspace) {
        eprintln!("✗ TUI 错误: {e}");
        std::process::exit(1);
    }
}

fn run_inner(workspace: PathBuf) -> io::Result<()> {
    enable_raw_mode()?;
    let mut stdout = io::stdout();
    stdout.execute(EnterAlternateScreen)?;
    stdout.execute(EnableMouseCapture)?;
    let _guard = TerminalGuard;

    let (log_tx, log_rx) = mpsc::sync_channel(1024);
    let sink = Arc::new(ChannelLogSink::new(log_tx));

    let mut textarea = TextArea::default();
    textarea.set_block(
        Block::default()
            .borders(Borders::ALL)
            .title(INPUT_TITLE),
    );
    textarea.set_placeholder_text(INPUT_PLACEHOLDER);

    let mut app = App {
        output_lines: vec![WELCOME.into()],
        output_scroll: 0,
        output_follow: true,
        output_viewport: 10,
        textarea,
        history: CommandHistory::default(),
        running: false,
        status: StatusState::Idle,
        workspace,
        log_rx,
        worker_rx: None,
    };

    let mut terminal = Terminal::new(ratatui::backend::CrosstermBackend::new(stdout))?;

    loop {
        terminal.draw(|f| draw_ui(f, &mut app))?;
        drain_events(&mut app);

        if event::poll(Duration::from_millis(POLL_MS))? {
            match event::read()? {
                Event::Key(key) => {
                    if handle_key(&mut app, key, sink.clone()) {
                        break;
                    }
                }
                Event::Mouse(mouse) => handle_mouse(&mut app, mouse),
                _ => {}
            }
        }
    }

    Ok(())
}

fn drain_events(app: &mut App) {
    while let Ok(ev) = app.log_rx.try_recv() {
        match ev {
            TuiEvent::Log { line, .. } => {
                app.push_output(line);
            }
            TuiEvent::Progress { stage } => {
                if let StatusState::Running { started, .. } = app.status {
                    app.status = StatusState::Running { stage, started };
                }
            }
        }
    }

    if let Some(rx) = app.worker_rx.as_ref() {
        if let Ok(msg) = rx.try_recv() {
            app.running = false;
            app.worker_rx = None;
            match msg {
                WorkerMsg::Ok(result) => {
                    let elapsed = match app.status {
                        StatusState::Running { started, .. } => started.elapsed(),
                        _ => Duration::ZERO,
                    };
                    app.push_output(format_sql_result(result));
                    app.status = StatusState::Done { elapsed };
                }
                WorkerMsg::Err(e) => {
                    let msg = e.to_string();
                    app.push_output(format!("ERROR: {msg}"));
                    app.status = StatusState::Error { msg };
                }
            }
            restore_input_block(&mut app.textarea);
            clear_textarea(&mut app.textarea);
        }
    }
}

fn handle_key(app: &mut App, key: KeyEvent, sink: Arc<dyn LogSink>) -> bool {
    if !app.running && is_execute_key(key) {
        execute_input(app, sink);
        return false;
    }

    if key.modifiers.contains(KeyModifiers::ALT) {
        match key.code {
            KeyCode::Up => {
                scroll_output_by(app, -1);
                return false;
            }
            KeyCode::Down => {
                scroll_output_by(app, 1);
                return false;
            }
            KeyCode::PageUp => {
                scroll_output_by(app, -(output_viewport_lines(app) as i32));
                return false;
            }
            KeyCode::PageDown => {
                scroll_output_by(app, output_viewport_lines(app) as i32);
                return false;
            }
            KeyCode::Home => {
                app.output_scroll = 0;
                app.output_follow = false;
                return false;
            }
            KeyCode::End => {
                app.scroll_output_to_bottom();
                return false;
            }
            _ => {}
        }
    }

    match key.code {
        KeyCode::Char('q') if !app.running && key.modifiers.is_empty() => return true,
        KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => return true,
        KeyCode::Char('l') if key.modifiers.contains(KeyModifiers::CONTROL) => {
            app.output_lines.clear();
            app.output_scroll = 0;
            app.output_follow = true;
            app.push_output("输出已清空".into());
            return false;
        }
        _ => {}
    }

    if !app.running {
        let current_text = textarea_text(&app.textarea);
        match key.code {
            KeyCode::Up if key.modifiers.is_empty() && cursor_on_first_line(&app.textarea) => {
                if let Some(text) = app.history.browse_up(&current_text) {
                    set_textarea_content(&mut app.textarea, &text);
                }
                return false;
            }
            KeyCode::Down if key.modifiers.is_empty() && cursor_on_last_line(&app.textarea) => {
                if let Some(text) = app.history.browse_down(&current_text) {
                    set_textarea_content(&mut app.textarea, &text);
                }
                return false;
            }
            _ => {}
        }
        app.textarea.input(key);
    }
    false
}

fn handle_mouse(app: &mut App, mouse: MouseEvent) {
    match mouse.kind {
        MouseEventKind::ScrollUp => scroll_output_by(app, -3),
        MouseEventKind::ScrollDown => scroll_output_by(app, 3),
        _ => {}
    }
}

fn scroll_output_by(app: &mut App, delta: i32) {
    let max = app.max_output_scroll();
    if delta < 0 {
        app.output_scroll = app
            .output_scroll
            .saturating_sub((-delta) as usize);
    } else {
        app.output_scroll = (app.output_scroll + delta as usize).min(max);
    }
    app.output_follow = app.output_scroll >= max;
}

fn output_viewport_lines(app: &App) -> usize {
    app.output_viewport.max(1)
}

fn execute_input(app: &mut App, sink: Arc<dyn LogSink>) {
    let sql = app.textarea.lines().join("\n");
    let trimmed = sql.trim().to_string();
    if trimmed.is_empty() {
        app.status = StatusState::Error {
            msg: "SQL 为空".into(),
        };
        return;
    }

    app.push_output(format!("> {trimmed}"));
    app.history.push_executed(trimmed.clone());

    if let Some(cmd) = parse_meta_command(&trimmed) {
        let out = run_meta(cmd, &app.workspace);
        let is_error = out.starts_with("ERROR:");
        app.push_output(out);
        clear_textarea(&mut app.textarea);
        app.status = if is_error {
            StatusState::Error {
                msg: "meta command failed".into(),
            }
        } else {
            StatusState::Idle
        };
        return;
    }

    app.running = true;
    let started = Instant::now();
    app.status = StatusState::Running {
        stage: "starting".into(),
        started,
    };
    lock_input_block(&mut app.textarea);

    let (tx, rx) = mpsc::channel();
    app.worker_rx = Some(rx);

    let workspace = app.workspace.clone();
    std::thread::spawn(move || {
        let result = (|| {
            let session = ElephantSession::builder()
                .app_name("elephant")
                .workspace(&workspace)
                .log_sink(sink)
                .build()?;
            session.sql(&trimmed)
        })();
        let msg = match result {
            Ok(r) => WorkerMsg::Ok(r),
            Err(e) => WorkerMsg::Err(e),
        };
        let _ = tx.send(msg);
    });
}

fn clear_textarea(textarea: &mut TextArea<'static>) {
    textarea.select_all();
    textarea.delete_char();
}

fn set_textarea_content(textarea: &mut TextArea<'static>, content: &str) {
    clear_textarea(textarea);
    for (i, line) in content.lines().enumerate() {
        if i > 0 {
            textarea.insert_newline();
        }
        textarea.insert_str(line);
    }
}

fn textarea_text(textarea: &TextArea<'_>) -> String {
    textarea.lines().join("\n")
}

fn cursor_on_first_line(textarea: &TextArea<'_>) -> bool {
    textarea.cursor().0 == 0
}

fn cursor_on_last_line(textarea: &TextArea<'_>) -> bool {
    let (row, _) = textarea.cursor();
    row == textarea.lines().len().saturating_sub(1)
}

fn lock_input_block(textarea: &mut TextArea<'static>) {
    textarea.set_block(
        Block::default()
            .borders(Borders::ALL)
            .title(" SQL (执行中…) ")
            .border_style(Style::default().fg(Color::DarkGray)),
    );
    textarea.set_placeholder_text("Executing…");
    textarea.set_style(Style::default().fg(Color::DarkGray));
}

fn restore_input_block(textarea: &mut TextArea<'static>) {
    textarea.set_block(
        Block::default()
            .borders(Borders::ALL)
            .title(INPUT_TITLE),
    );
    textarea.set_placeholder_text(INPUT_PLACEHOLDER);
    textarea.set_style(Style::default());
}

impl App {
    fn max_output_scroll(&self) -> usize {
        self.output_lines.len().saturating_sub(1)
    }

    fn scroll_output_to_bottom(&mut self) {
        self.output_scroll = self.max_output_scroll();
        self.output_follow = true;
    }

    fn push_output(&mut self, line: String) {
        for l in line.lines() {
            self.output_lines.push(l.to_string());
        }
        if self.output_lines.len() > MAX_OUTPUT_LINES {
            let excess = self.output_lines.len() - MAX_OUTPUT_LINES;
            self.output_lines.drain(0..excess);
            self.output_scroll = self.output_scroll.saturating_sub(excess);
        }
        if self.output_follow {
            self.scroll_output_to_bottom();
        }
    }
}

fn input_height(app: &App, terminal_height: u16) -> u16 {
    let max_h = ((terminal_height as f32) * INPUT_MAX_HEIGHT_RATIO).floor() as u16;
    let max_h = max_h.max(INPUT_MIN_HEIGHT);
    let lines = app.textarea.lines().len().max(1) as u16;
    // borders (top + bottom)
    let needed = lines + 2;
    needed.clamp(INPUT_MIN_HEIGHT, max_h)
}

fn draw_ui(f: &mut Frame, app: &mut App) {
    let total_h = f.area().height;
    let input_h = input_height(app, total_h);
    let status_h = 1u16;
    let output_h = total_h.saturating_sub(input_h + status_h);

    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(output_h),
            Constraint::Length(input_h),
            Constraint::Length(status_h),
        ])
        .split(f.area());

    draw_output(f, app, chunks[0]);
    f.render_widget(&app.textarea, chunks[1]);
    draw_status(f, app, chunks[2]);
}

fn draw_output(f: &mut Frame, app: &mut App, area: Rect) {
    let text: Vec<Line> = app
        .output_lines
        .iter()
        .map(|l| Line::from(Span::raw(l.as_str())))
        .collect();

    let inner = Block::default()
        .borders(Borders::ALL)
        .title(" Output ")
        .inner(area);
    let visible = inner.height as usize;
    app.output_viewport = visible;
    let max_scroll = app.output_lines.len().saturating_sub(visible.saturating_sub(1));
    let scroll = app.output_scroll.min(max_scroll);

    let block = Block::default()
        .borders(Borders::ALL)
        .title(" Output ");
    let para = Paragraph::new(text)
        .block(block)
        .wrap(Wrap { trim: false })
        .scroll((scroll as u16, 0));
    f.render_widget(para, area);

    if app.output_lines.len() > visible.saturating_sub(1) {
        let scrollbar = Scrollbar::new(ScrollbarOrientation::VerticalRight)
            .begin_symbol(Some("↑"))
            .end_symbol(Some("↓"));
        let mut state = ScrollbarState::new(app.output_lines.len())
            .position(scroll)
            .viewport_content_length(visible);
        f.render_stateful_widget(scrollbar, inner, &mut state);
    }
}

fn draw_status(f: &mut Frame, app: &App, area: Rect) {
    let ws = app.workspace.display();
    let line = match &app.status {
        StatusState::Idle => Line::from(vec![
            Span::styled("Ready", Style::default().fg(Color::Green)),
            Span::raw(format!(" | workspace={ws}")),
        ]),
        StatusState::Running { stage, started } => {
            let secs = started.elapsed().as_secs_f64();
            Line::from(vec![
                Span::styled("Running", Style::default().fg(Color::Yellow)),
                Span::raw(format!(": {stage} ({secs:.1}s) | workspace={ws}")),
            ])
        }
        StatusState::Done { elapsed } => Line::from(vec![
            Span::styled("Done", Style::default().fg(Color::Green)),
            Span::raw(format!(
                " in {:.1}s | workspace={ws}",
                elapsed.as_secs_f64()
            )),
        ]),
        StatusState::Error { msg } => Line::from(vec![
            Span::styled(
                format!("Error: {msg}"),
                Style::default()
                    .fg(Color::Red)
                    .add_modifier(Modifier::BOLD),
            ),
            Span::raw(format!(" | workspace={ws}")),
        ]),
    };
    f.render_widget(Paragraph::new(line), area);
}

#[cfg(test)]
mod tests {
    use super::commands::is_execute_key;
    use super::input_height;
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
    use tui_textarea::TextArea;

    #[test]
    fn execute_key_from_mod_reexported() {
        assert!(is_execute_key(KeyEvent::new(
            KeyCode::F(5),
            KeyModifiers::NONE
        )));
    }

    #[test]
    fn input_height_capped_at_thirty_percent() {
        let mut textarea = TextArea::default();
        for i in 0..20 {
            if i > 0 {
                textarea.insert_newline();
            }
            textarea.insert_str(&format!("line{i}"));
        }
        assert!(textarea.lines().len() >= 20);
        let h = input_height(
            &super::App {
                output_lines: vec![],
                output_scroll: 0,
                output_follow: true,
                output_viewport: 10,
                textarea,
                history: super::history::CommandHistory::default(),
                running: false,
                status: super::StatusState::Idle,
                workspace: std::path::PathBuf::from("."),
                log_rx: std::sync::mpsc::sync_channel(1).1,
                worker_rx: None,
            },
            24,
        );
        assert_eq!(h, 7); // 30% of 24 = 7.2 -> 7
    }
}
