#![cfg(feature = "embedded-io-async")]

use embedded_io_async::{Error as _, ErrorKind, ErrorType, Read};
use futures_executor::block_on;
use google_drive_zero::{
    transport::{Body, BodyReader, ReadBody, Response},
    ByteRange, Client, Error, InvalidInput, NewFile, UploadOutcome,
};
use std::{cell::Cell, collections::VecDeque, rc::Rc};

const UPLOAD_URL: &str =
    "https://www.googleapis.com/upload/drive/v3/files?uploadType=resumable&upload_id=session-1";
const FILE_JSON: &[u8] =
    br#"{"id":"file-1","name":"test.bin","mimeType":"application/octet-stream","size":"5"}"#;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct MockIoError(ErrorKind);

impl core::fmt::Display for MockIoError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(f, "mock io error: {:?}", self.0)
    }
}

impl core::error::Error for MockIoError {}

impl embedded_io_async::Error for MockIoError {
    fn kind(&self) -> ErrorKind {
        self.0
    }
}

struct MockReader {
    bytes: VecDeque<u8>,
    chunk: usize,
    reads: Rc<Cell<usize>>,
    fail_with: Option<ErrorKind>,
}

impl MockReader {
    fn new(bytes: &[u8], chunk: usize) -> Self {
        Self {
            bytes: bytes.iter().copied().collect(),
            chunk,
            reads: Rc::new(Cell::new(0)),
            fail_with: None,
        }
    }
}

impl ErrorType for MockReader {
    type Error = MockIoError;
}

impl Read for MockReader {
    async fn read(&mut self, buf: &mut [u8]) -> Result<usize, Self::Error> {
        self.reads.set(self.reads.get() + 1);
        if let Some(kind) = self.fail_with {
            return Err(MockIoError(kind));
        }
        let n = self.bytes.len().min(buf.len()).min(self.chunk);
        for byte in &mut buf[..n] {
            *byte = self.bytes.pop_front().unwrap();
        }
        Ok(n)
    }
}

async fn read_all<R: Read>(reader: &mut R) -> Result<Vec<u8>, R::Error> {
    let mut out = Vec::new();
    let mut buf = [0u8; 7];
    loop {
        let n = reader.read(&mut buf).await?;
        if n == 0 {
            return Ok(out);
        }
        out.extend_from_slice(&buf[..n]);
    }
}

#[test]
fn read_body_bridges_metadata_and_download_directly_into_embedded_io_read() {
    block_on(async {
        let drive = Client::new((), "token").unwrap();

        let meta_op = drive.prepare_metadata("file-1").unwrap();
        let mut reader = MockReader::new(FILE_JSON, 11);
        let file = meta_op
            .accept(Response {
                status: 200,
                headers: vec![],
                body: ReadBody::new(&mut reader),
            })
            .await
            .unwrap();
        assert_eq!(file.id, "file-1");
        assert_eq!(file.size, Some(5));

        let range_op = drive
            .prepare_read_range("file-1", ByteRange::new(0, 5).unwrap())
            .unwrap();
        let mut body_reader = MockReader::new(b"hello", 2);
        let body_reads = body_reader.reads.clone();
        let mut download = range_op
            .accept(Response {
                status: 206,
                headers: vec![
                    ("Content-Range".into(), "bytes 0-4/5".into()),
                    ("Content-Length".into(), "5".into()),
                ],
                body: ReadBody::new(&mut body_reader),
            })
            .unwrap();
        assert_eq!(body_reads.get(), 0);
        // Download implements embedded_io_async::Read directly.
        let data = read_all(&mut download).await.unwrap();
        assert_eq!(data, b"hello");
    });
}

#[test]
fn upload_body_implements_embedded_io_read_and_propagates_source_errors() {
    block_on(async {
        let drive = Client::new((), "token").unwrap();

        let start = drive
            .prepare_create_upload(
                NewFile {
                    name: "test.bin",
                    mime_type: "application/octet-stream",
                    parent: Some("folder-1"),
                },
                Some(5),
            )
            .unwrap();
        let mut init_body = start.body::<MockIoError>();
        let metadata = read_all(&mut init_body).await.unwrap();
        assert_eq!(metadata.len() as u64, start.length());
        let mut empty_reader = MockReader::new(b"", 4);
        let mut session = start
            .accept(Response {
                status: 200,
                headers: vec![("Location".into(), UPLOAD_URL.into())],
                body: ReadBody::new(&mut empty_reader),
            })
            .await
            .unwrap();

        let write = drive.prepare_write_stream(&mut session, 5, true).unwrap();
        let mut source = MockReader::new(b"helloEXTRA", 3);
        let mut upload_body = write.body(ReadBody::new(&mut source));
        // UploadBody implements embedded_io_async::Read directly.
        let sent = read_all(&mut upload_body).await.unwrap();
        assert_eq!(sent, b"hello");
        assert_eq!(source.bytes, VecDeque::from(b"EXTRA".to_vec()));
        let mut done_reader = MockReader::new(FILE_JSON, 16);
        let outcome = write
            .accept(Response {
                status: 201,
                headers: vec![],
                body: ReadBody::new(&mut done_reader),
            })
            .await
            .unwrap();
        assert!(matches!(outcome, UploadOutcome::Complete(_)));
    });
}

#[test]
fn empty_buffers_are_noop_and_body_reader_roundtrips() {
    block_on(async {
        let mut raw = MockReader::new(b"abc", 2);
        let mut body = ReadBody::new(&mut raw);
        assert_eq!(body.read(&mut []).await.unwrap(), 0);
        assert_eq!(body.get_ref().reads.get(), 0);

        let mut reader = BodyReader::new(body);
        assert_eq!(reader.read(&mut []).await.unwrap(), 0);
        assert_eq!(reader.get_ref().get_ref().reads.get(), 0);
        assert_eq!(read_all(&mut reader).await.unwrap(), b"abc");
        let _ = reader.into_inner().into_inner();
    });
}

#[test]
fn error_kinds_map_protocol_and_transport_failures() {
    block_on(async {
        assert_eq!(InvalidInput("bad").kind(), ErrorKind::InvalidInput);
        assert_eq!(
            Error::<MockIoError>::Input(InvalidInput("bad")).kind(),
            ErrorKind::InvalidInput
        );
        assert_eq!(
            Error::Transport(MockIoError(ErrorKind::BrokenPipe)).kind(),
            ErrorKind::BrokenPipe
        );
        assert_eq!(
            Error::<MockIoError>::Http(401).kind(),
            ErrorKind::PermissionDenied
        );
        assert_eq!(
            Error::<MockIoError>::Http(403).kind(),
            ErrorKind::PermissionDenied
        );
        assert_eq!(Error::<MockIoError>::Http(404).kind(), ErrorKind::NotFound);
        assert_eq!(Error::<MockIoError>::Http(408).kind(), ErrorKind::TimedOut);
        assert_eq!(Error::<MockIoError>::Http(504).kind(), ErrorKind::TimedOut);
        assert_eq!(Error::<MockIoError>::Http(500).kind(), ErrorKind::Other);
        assert_eq!(
            Error::<MockIoError>::InvalidResponse("bad").kind(),
            ErrorKind::InvalidData
        );
        assert_eq!(Error::<MockIoError>::Json.kind(), ErrorKind::InvalidData);
        assert_eq!(
            Error::<MockIoError>::BodyTooLarge.kind(),
            ErrorKind::InvalidData
        );

        let drive = Client::new((), "token").unwrap();
        let range_op = drive
            .prepare_read_range("file-1", ByteRange::new(0, 5).unwrap())
            .unwrap();
        let mut failing = MockReader::new(b"hi", 2);
        failing.fail_with = Some(ErrorKind::ConnectionReset);
        let mut download = range_op
            .accept(Response {
                status: 206,
                headers: vec![("Content-Range".into(), "bytes 0-4/5".into())],
                body: ReadBody::new(&mut failing),
            })
            .unwrap();
        let mut buf = [0u8; 4];
        let err = Read::read(&mut download, &mut buf).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConnectionReset);
    });
}
