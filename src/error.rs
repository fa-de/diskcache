#[derive(Debug)]
pub struct Error {
    message: String,
}

impl From<fjall::Error> for Error {
    fn from(e: fjall::Error) -> Self {
        Self {
            message: e.to_string(),
        }
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_fmt(format_args!("Cache error: {:?}", self.message.to_string()))
    }
}
