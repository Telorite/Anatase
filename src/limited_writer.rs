//! Потоковый ограничитель записи по байтовому лимиту.
//!
//! Один инвариант безопасности для всех загрузок: записать не более
//! заданного числа байт; попытка сверх лимита — ошибка, а не молчаливое
//! усечение. Семантика partial-write: запись длиннее остатка лимита
//! пишется частично (ровно до лимита), следующая непустая запись
//! получает `WriteZero`. Пустой буфер всегда `Ok(0)`, даже при
//! исчерпанном или нулевом лимите. Счётчик уменьшается только на
//! фактически записанное backend'ом; `Pending` и ошибки счётчик
//! не меняют. `attempted_bytes` считает байты, предъявленные
//! вызывающим кодом, — по нему диагностируется превышение.
use std::{
    io::{self, IoSlice},
    pin::Pin,
    task::{Context, Poll},
};

use tokio::io::AsyncWrite;

const EXCEEDED_MESSAGE: &str = "write exceeds byte limit";

pub struct LimitedWriter<W> {
    inner: W,
    limit: usize,
    remaining: usize,
    attempted: u64,
}

impl<W> LimitedWriter<W> {
    pub fn new(inner: W, limit: usize) -> Self {
        Self {
            inner,
            limit,
            remaining: limit,
            attempted: 0,
        }
    }

    pub fn limit(&self) -> usize {
        self.limit
    }

    /// Байт фактически записано backend'у.
    pub fn written_bytes(&self) -> usize {
        self.limit - self.remaining
    }

    /// Байт предъявлено вызывающим кодом (включая сверх-лимитные).
    pub fn attempted_bytes(&self) -> u64 {
        self.attempted
    }

    pub fn get_ref(&self) -> &W {
        &self.inner
    }

    pub fn into_inner(self) -> W {
        self.inner
    }
}

impl<W: AsyncWrite + Unpin> AsyncWrite for LimitedWriter<W> {
    fn poll_write(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        if buffer.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let this = self.get_mut();
        this.attempted = this.attempted.saturating_add(buffer.len() as u64);
        if this.remaining == 0 {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::WriteZero,
                EXCEEDED_MESSAGE,
            )));
        }
        let allowed = buffer.len().min(this.remaining);
        match Pin::new(&mut this.inner).poll_write(context, &buffer[..allowed]) {
            Poll::Ready(Ok(written)) => {
                this.remaining -= written;
                Poll::Ready(Ok(written))
            }
            other => other,
        }
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffers: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let total = buffers
            .iter()
            .fold(0usize, |sum, buffer| sum.saturating_add(buffer.len()));
        if total == 0 {
            return Poll::Ready(Ok(0));
        }
        let this = self.get_mut();
        this.attempted = this.attempted.saturating_add(total as u64);
        if this.remaining == 0 {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::WriteZero,
                EXCEEDED_MESSAGE,
            )));
        }
        // Обрезаем вектор по лимиту, чтобы backend не мог обойти его
        // через несколько буферов одним вызовом.
        let mut capped: Vec<IoSlice<'_>> = Vec::with_capacity(buffers.len());
        let mut budget = this.remaining;
        for buffer in buffers {
            if budget == 0 {
                break;
            }
            let taken = buffer.len().min(budget);
            capped.push(IoSlice::new(&buffer[..taken]));
            budget -= taken;
        }
        match Pin::new(&mut this.inner).poll_write_vectored(context, &capped) {
            Poll::Ready(Ok(written)) => {
                this.remaining -= written;
                Poll::Ready(Ok(written))
            }
            other => other,
        }
    }

    fn poll_flush(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(context)
    }

    fn poll_shutdown(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(context)
    }

    fn is_write_vectored(&self) -> bool {
        true
    }
}

/// Накопление в памяти под тем же лимитом.
pub struct LimitedBytesWriter {
    inner: LimitedWriter<Vec<u8>>,
}

impl LimitedBytesWriter {
    pub fn new(limit: usize) -> Self {
        Self {
            inner: LimitedWriter::new(Vec::with_capacity(limit.min(1024 * 1024)), limit),
        }
    }

    pub fn bytes(&self) -> &[u8] {
        self.inner.get_ref()
    }

    pub fn attempted_bytes(&self) -> u64 {
        self.inner.attempted_bytes()
    }

    pub fn written_bytes(&self) -> usize {
        self.inner.written_bytes()
    }

    pub fn into_inner(self) -> Vec<u8> {
        self.inner.into_inner()
    }
}

impl AsyncWrite for LimitedBytesWriter {
    fn poll_write(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(context, buffer)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffers: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write_vectored(context, buffers)
    }

    fn poll_flush(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(context)
    }

    fn poll_shutdown(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(context)
    }

    fn is_write_vectored(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::Waker;
    use tokio::io::AsyncWriteExt;

    fn cx() -> Context<'static> {
        Context::from_waker(Waker::noop())
    }

    #[test]
    fn exact_limit_succeeds_and_empty_write_is_free() {
        let mut writer = LimitedBytesWriter::new(4);
        let mut pinned = Pin::new(&mut writer);
        assert!(matches!(
            pinned.as_mut().poll_write(&mut cx(), b"1234"),
            Poll::Ready(Ok(4))
        ));
        assert!(matches!(
            pinned.as_mut().poll_write(&mut cx(), b""),
            Poll::Ready(Ok(0))
        ));
        assert_eq!(writer.bytes(), b"1234");
        assert_eq!(writer.written_bytes(), 4);
        assert_eq!(writer.attempted_bytes(), 4);
    }

    #[test]
    fn oversized_write_is_partial_then_write_zero_and_never_exceeds_limit() {
        let mut writer = LimitedBytesWriter::new(3);
        let mut pinned = Pin::new(&mut writer);
        assert!(matches!(
            pinned.as_mut().poll_write(&mut cx(), b"abcd"),
            Poll::Ready(Ok(3))
        ));
        match pinned.as_mut().poll_write(&mut cx(), b"d") {
            Poll::Ready(Err(error)) => assert_eq!(error.kind(), io::ErrorKind::WriteZero),
            other => panic!("expected WriteZero, got {other:?}"),
        }
        assert_eq!(writer.bytes(), b"abc");
        assert_eq!(writer.attempted_bytes(), 5);
    }

    #[test]
    fn zero_limit_rejects_nonempty_but_allows_empty() {
        let mut writer = LimitedBytesWriter::new(0);
        let mut pinned = Pin::new(&mut writer);
        assert!(matches!(
            pinned.as_mut().poll_write(&mut cx(), b""),
            Poll::Ready(Ok(0))
        ));
        assert!(matches!(
            pinned.as_mut().poll_write(&mut cx(), b"x"),
            Poll::Ready(Err(_))
        ));
        assert!(writer.bytes().is_empty());
    }

    #[derive(Default)]
    struct PendingThenOkWriter {
        polls: usize,
        bytes: Vec<u8>,
        flushed: bool,
        shutdown: bool,
    }

    impl AsyncWrite for PendingThenOkWriter {
        fn poll_write(
            mut self: Pin<&mut Self>,
            _context: &mut Context<'_>,
            buffer: &[u8],
        ) -> Poll<io::Result<usize>> {
            self.polls += 1;
            if self.polls < 3 {
                _context.waker().wake_by_ref();
                return Poll::Pending;
            }
            // Backend пишет максимум по 2 байта за вызов.
            let taken = buffer.len().min(2);
            self.bytes.extend_from_slice(&buffer[..taken]);
            Poll::Ready(Ok(taken))
        }

        fn poll_flush(
            mut self: Pin<&mut Self>,
            _context: &mut Context<'_>,
        ) -> Poll<io::Result<()>> {
            self.flushed = true;
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(
            mut self: Pin<&mut Self>,
            _context: &mut Context<'_>,
        ) -> Poll<io::Result<()>> {
            self.shutdown = true;
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn pending_and_backend_partial_writes_move_counter_by_written_only() {
        let mut writer = LimitedWriter::new(PendingThenOkWriter::default(), 4);
        writer.write_all(b"abcd").await.unwrap();
        assert_eq!(writer.written_bytes(), 4);
        assert_eq!(writer.get_ref().bytes, b"abcd");
        writer.flush().await.unwrap();
        writer.shutdown().await.unwrap();
        assert!(writer.get_ref().flushed);
        assert!(writer.get_ref().shutdown);
    }

    #[derive(Default)]
    struct FailingWriter;

    impl AsyncWrite for FailingWriter {
        fn poll_write(
            self: Pin<&mut Self>,
            _context: &mut Context<'_>,
            _buffer: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Ready(Err(io::Error::new(io::ErrorKind::BrokenPipe, "boom")))
        }

        fn poll_flush(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[test]
    fn backend_error_propagates_without_moving_counter() {
        let mut writer = LimitedWriter::new(FailingWriter, 8);
        match Pin::new(&mut writer).poll_write(&mut cx(), b"data") {
            Poll::Ready(Err(error)) => assert_eq!(error.kind(), io::ErrorKind::BrokenPipe),
            other => panic!("expected BrokenPipe, got {other:?}"),
        }
        assert_eq!(writer.written_bytes(), 0);
        assert_eq!(writer.attempted_bytes(), 4);
    }

    #[tokio::test]
    async fn vectored_write_cannot_bypass_limit() {
        let mut writer = LimitedBytesWriter::new(5);
        let written = writer
            .write_vectored(&[IoSlice::new(b"abc"), IoSlice::new(b"defgh")])
            .await
            .unwrap();
        assert_eq!(written, 5);
        assert_eq!(writer.bytes(), b"abcde");
        assert_eq!(writer.attempted_bytes(), 8);
        let error = writer
            .write_vectored(&[IoSlice::new(b"x")])
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::WriteZero);
        assert_eq!(writer.bytes(), b"abcde");
    }
}
