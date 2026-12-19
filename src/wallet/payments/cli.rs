use crate::{
    control::{self, Command, Response, ResponseResult, ResponseValue},
    wallet::{
        format_amount,
        payments::{parse_amount, WithdrawalResult, MAX_SLATEPACK_BYTES},
    },
    Error, Result,
};
use std::{
    io::{self, BufRead, Read, Write},
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc, Arc,
    },
    time::Duration,
};

pub fn run(data: &std::path::Path) -> Result<String> {
    let cancelled = Arc::new(AtomicBool::new(false));
    let signal = cancelled.clone();
    ctrlc::set_handler(move || signal.store(true, Ordering::Release))
        .map_err(|error| Error::Message(error.to_string()))?;
    let input = Input::new();
    let mut value = call(data, Command::Withdraw { amount: None }, &cancelled, None)?;
    if matches!(value, WithdrawalResult::Completed) {
        return Ok(
            "Withdrawal finalized and saved. G2Pool will retry broadcast until confirmed.".into(),
        );
    }
    if matches!(value, WithdrawalResult::Idle) {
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
            Command::Withdraw {
                amount: Some(amount),
            },
            &cancelled,
            None,
        )?;
    }
    let WithdrawalResult::AwaitingResponse {
        id,
        amount,
        fee,
        slatepack,
    } = value
    else {
        return Err(Error::Invalid("daemon returned an invalid Slatepack offer"));
    };
    let total = amount
        .checked_add(fee)
        .ok_or(Error::Invalid("withdrawal total debit"))?;
    println!(
        "Amount: {}\nFee: {}\nTotal debit: {}",
        format_amount(amount),
        format_amount(fee),
        format_amount(total)
    );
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
            let result = response_value(control::call(
                data,
                Command::CancelWithdrawal { id: Some(id) },
            )?)?;
            return Ok(if matches!(result, WithdrawalResult::Cancelled) {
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
            return Err(Error::Capacity("reply Slatepack"));
        }
        if value.trim().ends_with("ENDSLATEPACK.") {
            break;
        }
    }
    match call(
        data,
        Command::WithdrawalReply {
            slatepack: response,
        },
        &cancelled,
        Some(&id),
    )? {
        WithdrawalResult::Completed => Ok(
            "Withdrawal finalized and saved. G2Pool will retry broadcast until confirmed.".into(),
        ),
        WithdrawalResult::NoPendingWithdrawal => Ok("No pending withdrawal to finalize.".into()),
        _ => Err(Error::Invalid("daemon response to withdrawal")),
    }
}
fn response_value(response: Response) -> Result<WithdrawalResult> {
    match response.result {
        ResponseResult::Ok {
            value: ResponseValue::Withdrawal(value),
        } => Ok(value),
        ResponseResult::Ok { .. } => Err(Error::Invalid("daemon response to withdrawal")),
        ResponseResult::Err { message, .. } => Err(Error::Message(message)),
    }
}
fn call(
    data: &std::path::Path,
    command: Command,
    cancelled: &AtomicBool,
    expected_id: Option<&str>,
) -> Result<WithdrawalResult> {
    std::thread::scope(|scope| {
        let (send, receive) = mpsc::sync_channel(1);
        scope.spawn(move || {
            let _ = send.send(control::call(data, command));
        });
        let response = if let Some(response) = wait(&receive, cancelled)? {
            response?
        } else {
            let result = response_value(control::call(
                data,
                Command::CancelWithdrawal {
                    id: expected_id.map(str::to_owned),
                },
            )?)?;
            if matches!(result, WithdrawalResult::Cancelled) {
                return Err(Error::Cancelled);
            }
            receive
                .recv()
                .map_err(|_| Error::Message("withdrawal connection stopped".into()))??
        };
        response_value(response)
    })
}

fn prompt(text: &str) -> Result<()> {
    print!("{text}");
    std::io::stdout().flush()?;
    Ok(())
}

fn wait<T>(receive: &mpsc::Receiver<T>, cancelled: &AtomicBool) -> Result<Option<T>> {
    while !cancelled.load(Ordering::Acquire) {
        match receive.recv_timeout(Duration::from_millis(100)) {
            Ok(value) => return Ok(Some(value)),
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                return Err(Error::Message(
                    "withdrawal input or connection stopped".into(),
                ));
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
        }
    }
    Ok(None)
}

struct Input {
    request: mpsc::Sender<()>,
    lines: mpsc::Receiver<Result<Option<String>>>,
}

impl Input {
    fn new() -> Self {
        let (request, requests) = mpsc::channel();
        let (send, lines) = mpsc::sync_channel(1);
        // Stdin can block indefinitely, so leave the reader detached if cancelled.
        std::thread::spawn(move || {
            while requests.recv().is_ok() {
                if send.send(read_line()).is_err() {
                    break;
                }
            }
        });
        Self { request, lines }
    }

    fn line(&self, cancelled: &AtomicBool) -> Result<Option<String>> {
        if cancelled.load(Ordering::Acquire) {
            return Ok(None);
        }
        self.request
            .send(())
            .map_err(|_| Error::Message("withdrawal input stopped".into()))?;
        match wait(&self.lines, cancelled)? {
            Some(line) if !cancelled.load(Ordering::Acquire) => line,
            _ => Ok(None),
        }
    }
}

fn read_line() -> Result<Option<String>> {
    let mut line = String::new();
    let count = io::stdin()
        .lock()
        .take((MAX_SLATEPACK_BYTES + 3) as u64)
        .read_line(&mut line)?;
    if count > MAX_SLATEPACK_BYTES + 2 {
        return Err(Error::Capacity("input"));
    }
    if count == 0 {
        return Ok(None);
    }
    line.truncate(line.trim_end_matches(['\r', '\n']).len());
    if line.len() > MAX_SLATEPACK_BYTES {
        return Err(Error::Capacity("input"));
    }
    Ok(Some(line))
}
