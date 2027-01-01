//! Live child pipe I/O. Only the supervisor owns and reaps the child.

use super::progress::{reserve_capacity, Progress};
use super::validator::OutputValidator;
use super::{
    cancelled, BudgetedInput, HlsFailure, Observer, ProcessOutput, STDERR_TAIL, STDOUT_READ, TS,
};
#[cfg(test)]
use super::{TestFault, INPUT_BYTES};
use media::audio::TransportLayout;
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;

pub(super) async fn stdin_pump<W: AsyncWrite + Unpin>(
    mut stdin: W,
    mut input: mpsc::Receiver<BudgetedInput>,
    mut cancel: watch::Receiver<bool>,
    progress: Arc<Progress>,
    observer: Observer,
) -> Result<(), HlsFailure> {
    #[cfg(test)]
    match observer.fault {
        TestFault::StdinError => return Err(HlsFailure::Pipe),
        TestFault::StdinPanic => panic!("injected stdin pump panic"),
        _ => {}
    }
    loop {
        observe!(observer, c, {
            c.input_recv_waits += 1;
        });
        let item = tokio::select! {
            biased;
            _ = cancelled(&mut cancel) => return Ok(()),
            item = input.recv() => item.ok_or(HlsFailure::Pipe)?,
        };
        if item.is_empty() {
            continue;
        }
        observe!(observer, c, {
            c.max_input_bytes = c
                .max_input_bytes
                .max(INPUT_BYTES - item.permit.semaphore().available_permits());
            c.writes_started += 1;
        });
        progress.clock.lock().unwrap().pending(Instant::now());
        progress.changed.notify_one();
        let mut offset = 0;
        while offset < item.len() {
            observe!(observer, c, {
                c.stdin_write_waits += 1;
            });
            // Serialize the nonblocking write and its acceptance record against
            // stdout observations. No lock crosses an await: a Pending poll drops
            // the guard before yielding. Output can never retire a successful
            // write and then be overwritten by late acceptance accounting.
            let write = std::future::poll_fn(|cx| {
                let mut clock = progress.clock.lock().unwrap();
                let result =
                    std::pin::Pin::new(&mut stdin).poll_write(cx, &item.as_slice()[offset..]);
                if matches!(result, std::task::Poll::Ready(Ok(n)) if n > 0) {
                    clock.accepted();
                }
                result
            });
            let n = tokio::select! {
                biased;
                _ = cancelled(&mut cancel) => return Ok(()),
                n = write => n.map_err(|_| HlsFailure::Pipe)?,
            };
            if n == 0 {
                return Err(HlsFailure::Pipe);
            }
            offset += n;
            #[cfg(test)]
            if observer.fault == TestFault::OutputBetweenWriteAndAccounting {
                // Inject a logical valid-output event in the physical-write/accounting
                // window. This does not run a codec or claim real stdout activity.
                progress.clock.lock().unwrap().output(Instant::now());
                observe!(observer, c, {
                    c.accounting_window_output_events += 1;
                });
            }
        }
        // Free the allocation and charge together; partial writes never release
        // permits for storage the Vec still owns.
        drop(item);
        progress.clock.lock().unwrap().drained();
        progress.changed.notify_one();
        observe!(observer, c, {
            c.writes_completed += 1;
        });
    }
}

pub(super) async fn stderr_pump<R: AsyncRead + Unpin>(
    mut stderr: R,
    mut cancel: watch::Receiver<bool>,
    observer: Observer,
) -> Result<(), HlsFailure> {
    #[cfg(test)]
    match observer.fault {
        TestFault::StderrError => return Err(HlsFailure::Pipe),
        TestFault::StderrPanic => panic!("injected stderr pump panic"),
        _ => {}
    }
    let mut read = [0; 4096];
    let mut tail = [0; STDERR_TAIL];
    let mut len = 0;
    loop {
        observe!(observer, c, {
            c.stderr_read_waits += 1;
        });
        let n = tokio::select! {
            biased;
            _ = cancelled(&mut cancel) => return Ok(()),
            n = stderr.read(&mut read) => n.map_err(|_| HlsFailure::Pipe)?,
        };
        if n == 0 {
            return Err(HlsFailure::Pipe);
        }
        let keep = len.min(STDERR_TAIL - n);
        tail.copy_within(len - keep..len, 0);
        tail[keep..keep + n].copy_from_slice(&read[..n]);
        len = keep + n;
        observe!(observer, c, {
            c.max_stderr_tail = c.max_stderr_tail.max(len);
            c.stderr_bytes_read += n;
        });
    }
}

pub(super) async fn stdout_pump<R: AsyncRead + Unpin, O: ProcessOutput>(
    mut stdout: R,
    layout: TransportLayout,
    output: O,
    mut cancel: watch::Receiver<bool>,
    progress: Arc<Progress>,
    observer: Observer,
) -> Result<(), HlsFailure> {
    #[cfg(test)]
    match observer.fault {
        TestFault::StdoutError => return Err(HlsFailure::Pipe),
        TestFault::StdoutPanic => panic!("injected stdout pump panic"),
        _ => {}
    }
    #[cfg(test)]
    if observer.harness_prefix {
        let mut prefix = [0; b"\nrunning 1 test\n".len()];
        tokio::select! {
            biased;
            _ = cancelled(&mut cancel) => return Ok(()),
            r = stdout.read_exact(&mut prefix) => r.map_err(|_| HlsFailure::Pipe)?,
        };
        if prefix != *b"\nrunning 1 test\n" {
            return Err(HlsFailure::OutputInvalid);
        }
        observe!(observer, c, {
            c.harness_prefix_seen += 1;
        });
    }
    let mut read = [0; STDOUT_READ];
    let mut packet = [0; TS];
    let mut staged = 0;
    let mut validator = OutputValidator::new(layout);
    loop {
        observe!(observer, c, {
            c.stdout_read_waits += 1;
        });
        let n = {
            let reading = stdout.read(&mut read);
            tokio::pin!(reading);
            let mut flushed = false;
            tokio::select! {
                biased;
                _ = cancelled(&mut cancel) => return Ok(()),
                n = std::future::poll_fn(|cx| {
                    let result = std::future::Future::poll(reading.as_mut(), cx);
                    if result.is_pending() && !flushed {
                        // Coalesce continuously available reads, but do not hold
                        // low-volume valid output across an actual input wait.
                        let publishing = progress.publishing.lock().unwrap();
                        if *publishing { output.flush_pending(); }
                        flushed = true;
                    }
                    result
                }) => n.map_err(|_| HlsFailure::Pipe)?,
            }
        };
        observe!(observer, c, {
            c.max_stdout_read = c.max_stdout_read.max(n);
            c.stdout_bytes_read += n;
        });
        if n == 0 {
            let publishing = progress.publishing.lock().unwrap();
            if !*publishing {
                return Ok(());
            }
            output.flush_pending();
            return Err(if staged != 0 {
                HlsFailure::OutputInvalid
            } else {
                HlsFailure::Pipe
            });
        }
        let mut offset = 0;
        while offset < n {
            let take = (TS - staged).min(n - offset);
            packet[staged..staged + take].copy_from_slice(&read[offset..offset + take]);
            offset += take;
            staged += take;
            if staged == TS {
                observe!(observer, c, {
                    c.output_packets_received += 1;
                });
                if !*progress.publishing.lock().unwrap() {
                    return Ok(());
                }
                let accepted = validator.packet_batch(&packet)?;
                let reservation = if accepted.len == 0 {
                    None
                } else {
                    Some(tokio::select! {
                        biased;
                        _ = cancelled(&mut cancel) => return Ok(()),
                        permit = reserve_capacity(output.reserve_batch(&accepted), progress.clone(), &observer) => permit?,
                    })
                };
                let publishing = progress.publishing.lock().unwrap();
                if !*publishing {
                    return Ok(());
                }
                #[cfg(test)]
                if observer.fault == TestFault::OutputFeedPanic {
                    panic!("injected output panic while publication lock is held");
                }
                if let Some(reservation) = reservation {
                    output.publish(reservation, accepted);
                }
                progress.clock.lock().unwrap().output(Instant::now());
                progress.changed.notify_one();
                observe!(observer, c, {
                    c.valid_packets += 1;
                });
                staged = 0;
            }
            observe!(observer, c, {
                c.max_framing = c.max_framing.max(staged);
            });
        }
    }
}
