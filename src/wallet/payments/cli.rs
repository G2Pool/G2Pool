use crate::wallet::payments::{parse_amount, MAX_SLATEPACK_BYTES};
use anyhow::{bail, Context, Result};
use std::{
    io::{self, BufRead, Read, Write},
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc, Arc,
    },
    time::Duration,
};

pub fn run(data: &std::path::Path) -> Result<String> {
    if !crate::control::socket_path(data).is_file() {
        bail!("G2Pool daemon control socket unavailable; start the daemon first");
    }
    let cancelled = Arc::new(AtomicBool::new(false));
    let signal = cancelled.clone();
    ctrlc::set_handler(move || signal.store(true, Ordering::Release))?;
    let mut input = Input::new();
    let mut value = call(
        data,
        crate::control::Command::Withdraw { amount: None },
        &cancelled,
    )?;
    if value["state"] == "completed" {
        return Ok("Withdrawal submitted to Grin. G2Pool will retry it until confirmed.".into());
    }
    if value["state"] == "idle" {
        let amount = loop {
            prompt("Amount to withdraw (GRIN, plus transaction fee; Ctrl+C to cancel): ")?;
            let Some(value) = input.line(&cancelled)? else {
                return Ok("Withdrawal cancelled.".into());
            };
            match parse_amount(value.trim()) {
                Ok(amount) => break amount,
                Err(error) => println!("{error}"),
            }
        };
        value = call(
            data,
            crate::control::Command::Withdraw {
                amount: Some(amount),
            },
            &cancelled,
        )?;
    }
    let slatepack = value["slatepack"]
        .as_str()
        .context("daemon returned an invalid Slatepack offer")?;
    println!("\nCopy this Slatepack into your receiving wallet:\n{slatepack}\n");
    println!("Paste the reply Slatepack, ending with ENDSLATEPACK. (Ctrl+C to cancel):");
    let mut response = String::new();
    loop {
        let Some(value) = input.line(&cancelled)? else {
            if !cancelled.load(Ordering::Acquire) {
                return Ok(
                    "Input ended before reply Slatepack; withdrawal left pending. Run `g2pool wallet withdraw` to resume."
                        .into(),
                );
            }
            let result = response_value(crate::control::call(
                data,
                crate::control::Command::CancelWithdrawal,
            )?)?;
            return Ok(if result["state"] == "cancelled" {
                "Withdrawal cancelled."
            } else {
                "No pending unsigned withdrawal to cancel."
            }
            .into());
        };
        if !response.is_empty() {
            response.push('\n');
        }
        response.push_str(value.trim());
        if response.len() > MAX_SLATEPACK_BYTES {
            bail!("reply Slatepack is too large");
        }
        if value.trim().ends_with("ENDSLATEPACK.") {
            break;
        }
    }
    call(
        data,
        crate::control::Command::WithdrawalReply {
            slatepack: response,
        },
        &cancelled,
    )?;
    Ok("Withdrawal submitted to Grin. G2Pool will retry it until confirmed.".into())
}
fn response_value(response: crate::control::Response) -> Result<serde_json::Value> {
    match response.result {
        crate::control::ResponseResult::Ok { value } => Ok(value),
        crate::control::ResponseResult::Err { message, .. } => bail!(message),
    }
}
fn call(
    data: &std::path::Path,
    command: crate::control::Command,
    cancelled: &AtomicBool,
) -> Result<serde_json::Value> {
    std::thread::scope(|scope| {
        let (send, receive) = mpsc::sync_channel(1);
        scope.spawn(move || {
            let _ = send.send(crate::control::call(data, command));
        });
        let mut cancellation_requested = false;
        loop {
            if cancelled.load(Ordering::Acquire) && !cancellation_requested {
                let result = response_value(crate::control::call(
                    data,
                    crate::control::Command::CancelWithdrawal,
                )?)?;
                if result["state"] == "cancelled" {
                    bail!("Withdrawal cancelled.");
                }
                cancellation_requested = true;
            }
            match receive.recv_timeout(Duration::from_millis(100)) {
                Ok(response) => return response_value(response?),
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    bail!("withdrawal connection stopped")
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
            }
        }
    })
}

fn prompt(text: &str) -> Result<()> {
    print!("{text}");
    std::io::stdout().flush()?;
    Ok(())
}

struct Input {
    request: mpsc::Sender<()>,
    lines: mpsc::Receiver<Result<Option<String>>>,
}

impl Input {
    fn new() -> Self {
        let (request, requests) = mpsc::channel();
        let (send, lines) = mpsc::channel();
        std::thread::spawn(move || {
            while requests.recv().is_ok() {
                let line = Self::read_line();
                let done = !matches!(line, Ok(Some(_)));
                if send.send(line).is_err() || done {
                    break;
                }
            }
        });
        Self { request, lines }
    }

    fn read_line() -> Result<Option<String>> {
        let mut line = String::new();
        let count = io::stdin()
            .lock()
            .take((MAX_SLATEPACK_BYTES + 3) as u64)
            .read_line(&mut line)?;
        if count > MAX_SLATEPACK_BYTES + 2 {
            bail!("input is too large");
        }
        if count == 0 {
            return Ok(None);
        }
        line.truncate(line.trim_end_matches(['\r', '\n']).len());
        if line.len() > MAX_SLATEPACK_BYTES {
            bail!("input is too large");
        }
        Ok(Some(line))
    }

    fn line(&mut self, cancelled: &AtomicBool) -> Result<Option<String>> {
        if cancelled.load(Ordering::Acquire) {
            return Ok(None);
        }
        let _ = self.request.send(());
        while !cancelled.load(Ordering::Acquire) {
            match self.lines.recv_timeout(Duration::from_millis(100)) {
                Ok(line) if !cancelled.load(Ordering::Acquire) => return line,
                Ok(_) | Err(mpsc::RecvTimeoutError::Disconnected) => return Ok(None),
                Err(mpsc::RecvTimeoutError::Timeout) => {}
            }
        }
        Ok(None)
    }
}
