//! `elephant sql --tui` 交互界面。

mod sink;

use std::io;
use std::path::PathBuf;
use std::sync::mpsc::{self, Receiver};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crossterm::event::{self, Event, KeyCode, KeyEvent, KeyModifiers};
use crossterm::terminal::{
    disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen,
};
use crossterm::ExecutableCommand;
use elephant_common::error::PipelineError;
use elephant_session::{ElephantSession, LogSink, SqlResult};
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Paragraph, Wrap};
use ratatui::{Frame, Terminal};
use tui_textarea::TextArea;

use crate::sql_cmd::format_sql_result;
use sink::ChannelLogSink;

const MAX_OUTPUT_LINES: usize = 5000;
const POLL_MS: u64 = 50;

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
    output_scroll: u16,
    textarea: TextArea<'static>,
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
    let _guard = TerminalGuard;

    let (log_tx, log_rx) = mpsc::sync_channel(1024);
    let sink = Arc::new(ChannelLogSink::new(log_tx));

    let mut textarea = TextArea::default();
    textarea.set_block(
        Block::default()
            .borders(Borders::ALL)
            .title(" SQL (Ctrl+Enter 执行) "),
    );
    textarea.set_placeholder_text("输入 Spark-SQL…");

    let mut app = App {
        output_lines: vec!["Elephant SQL TUI — Ctrl+Enter 执行, Ctrl+L 清屏, q 退出".into()],
        output_scroll: 0,
        textarea,
        running: false,
        status: StatusState::Idle,
        workspace,
        log_rx,
        worker_rx: None,
    };

    let mut terminal = Terminal::new(ratatui::backend::CrosstermBackend::new(stdout))?;

    loop {
        terminal.draw(|f| draw_ui(f, &app))?;
        drain_events(&mut app);

        if event::poll(Duration::from_millis(POLL_MS))? {
            if let Event::Key(key) = event::read()? {
                if handle_key(&mut app, key, sink.clone()) {
                    break;
                }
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
            restore_input_block(&mut app.textarea, false);
        }
    }
}

fn handle_key(app: &mut App, key: KeyEvent, sink: Arc<dyn LogSink>) -> bool {
    match key.code {
        KeyCode::Char('q') if !app.running && key.modifiers.is_empty() => return true,
        KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => return true,
        KeyCode::Char('l') if key.modifiers.contains(KeyModifiers::CONTROL) => {
            app.output_lines.clear();
            app.output_scroll = 0;
            app.push_output("输出已清空".into());
            return false;
        }
        KeyCode::Enter if key.modifiers.contains(KeyModifiers::CONTROL) => {
            if !app.running {
                spawn_worker(app, sink);
            }
            return false;
        }
        _ => {}
    }

    if !app.running {
        app.textarea.input(key);
    }
    false
}

fn spawn_worker(app: &mut App, sink: Arc<dyn LogSink>) {
    let sql = app.textarea.lines().join("\n");
    let trimmed = sql.trim().to_string();
    if trimmed.is_empty() {
        app.status = StatusState::Error {
            msg: "SQL 为空".into(),
        };
        return;
    }

    app.push_output(format!("> {trimmed}"));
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

fn restore_input_block(textarea: &mut TextArea<'static>, _running: bool) {
    textarea.set_block(
        Block::default()
            .borders(Borders::ALL)
            .title(" SQL (Ctrl+Enter 执行) "),
    );
    textarea.set_placeholder_text("输入 Spark-SQL…");
    textarea.set_style(Style::default());
}

impl App {
    fn push_output(&mut self, line: String) {
        for l in line.lines() {
            self.output_lines.push(l.to_string());
        }
        if self.output_lines.len() > MAX_OUTPUT_LINES {
            let excess = self.output_lines.len() - MAX_OUTPUT_LINES;
            self.output_lines.drain(0..excess);
        }
        self.output_scroll = self.output_lines.len().saturating_sub(1) as u16;
    }
}

fn draw_ui(f: &mut Frame, app: &App) {
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Percentage(70),
            Constraint::Percentage(25),
            Constraint::Length(1),
        ])
        .split(f.area());

    draw_output(f, app, chunks[0]);
    f.render_widget(&app.textarea, chunks[1]);
    draw_status(f, app, chunks[2]);
}

fn draw_output(f: &mut Frame, app: &App, area: Rect) {
    let text: Vec<Line> = app
        .output_lines
        .iter()
        .map(|l| Line::from(Span::raw(l.as_str())))
        .collect();
    let visible = area.height.saturating_sub(2) as usize;
    let scroll = app.output_scroll as usize;
    let offset = scroll.saturating_sub(visible.saturating_sub(1));

    let block = Block::default()
        .borders(Borders::ALL)
        .title(" Output ");
    let para = Paragraph::new(text)
        .block(block)
        .wrap(Wrap { trim: false })
        .scroll((offset as u16, 0));
    f.render_widget(para, area);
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
