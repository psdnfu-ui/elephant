//! TUI 日志 channel sink。

use std::sync::mpsc::SyncSender;

use elephant_session::LogSink;

use super::TuiEvent;

pub struct ChannelLogSink {
    tx: SyncSender<TuiEvent>,
}

impl ChannelLogSink {
    pub fn new(tx: SyncSender<TuiEvent>) -> Self {
        Self { tx }
    }
}

impl LogSink for ChannelLogSink {
    fn emit(&self, _level: &str, msg: &str) {
        let _ = self.tx.send(TuiEvent::Log {
            line: msg.to_string(),
        });
    }

    fn progress(&self, stage: &str) {
        let _ = self.tx.send(TuiEvent::Progress {
            stage: stage.to_string(),
        });
    }
}
