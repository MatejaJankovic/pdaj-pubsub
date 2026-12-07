//! Parsiranje komandi protokola (vidi PROTOCOL.md).
//!
//! Parser ne alocira memoriju: `Command<'a>` sadrži reference (`&'a str`) na delove
//! ulazne linije. Životni vek `'a` kaže kompajleru da komanda ne sme da nadživi liniju
//! iz koje je napravljena. Ako je tema potrebna duže (npr. u mapi pretplata), pozivalac
//! sam pravi kopiju sa `to_string()`.

/// Maksimalna dužina jedne linije (bez `\n`), 1 MiB.
pub const MAX_LINE_LENGTH: usize = 1024 * 1024;

/// Jedna komanda koju klijent šalje serveru.
#[derive(Debug, PartialEq, Eq)]
pub enum Command<'a> {
    Subscribe(&'a str),
    Unsubscribe(&'a str),
    Publish { topic: &'a str, message: &'a str },
}

/// Greške parsiranja. Tekst greške (metoda `reason`) je deo protokola
/// i identičan je u Kotlin serveru.
#[derive(Debug, PartialEq, Eq)]
pub enum ParseError {
    Empty,
    UnknownCommand,
    MissingTopic,
    InvalidTopic,
    MissingMessage,
}

impl ParseError {
    pub fn reason(&self) -> &'static str {
        match self {
            ParseError::Empty => "empty command",
            ParseError::UnknownCommand => "unknown command",
            ParseError::MissingTopic => "missing topic",
            ParseError::InvalidTopic => "invalid topic",
            ParseError::MissingMessage => "missing message",
        }
    }
}

/// Parsira jednu liniju (bez završnog `\n`) u komandu.
///
/// Elizija životnih vekova: potpis je zapravo
/// `fn parse_line<'a>(line: &'a str) -> Result<Command<'a>, ParseError>`,
/// pa je jasno da rezultat pozajmljuje iz `line`.
pub fn parse_line(line: &str) -> Result<Command<'_>, ParseError> {
    // `\r` na kraju dolazi od klijenata koji šalju "\r\n" (npr. telnet na Windowsu).
    let line = line.strip_suffix('\r').unwrap_or(line);
    if line.is_empty() {
        return Err(ParseError::Empty);
    }

    // Deli liniju na ključnu reč i ostatak. Ako razmaka nema, ostatak je prazan.
    let (keyword, rest) = line.split_once(' ').unwrap_or((line, ""));

    if keyword.eq_ignore_ascii_case("SUBSCRIBE") {
        parse_topic(rest).map(Command::Subscribe)
    } else if keyword.eq_ignore_ascii_case("UNSUBSCRIBE") {
        parse_topic(rest).map(Command::Unsubscribe)
    } else if keyword.eq_ignore_ascii_case("PUBLISH") {
        if rest.is_empty() {
            return Err(ParseError::MissingTopic);
        }
        // Tema je do prvog razmaka, poruka je sve posle njega (može sadržati razmake).
        match rest.split_once(' ') {
            Some(("", _)) => Err(ParseError::MissingTopic),
            Some((topic, message)) => Ok(Command::Publish { topic, message }),
            None => Err(ParseError::MissingMessage),
        }
    } else {
        Err(ParseError::UnknownCommand)
    }
}

/// Tema mora biti neprazna i bez razmaka.
fn parse_topic(rest: &str) -> Result<&str, ParseError> {
    if rest.is_empty() {
        Err(ParseError::MissingTopic)
    } else if rest.contains(' ') {
        Err(ParseError::InvalidTopic)
    } else {
        Ok(rest)
    }
}

/// Pravi liniju koju server šalje pretplatnicima: `MESSAGE <topic> <message>\n`.
pub fn format_message(topic: &str, message: &str) -> String {
    // Unapred rezervišemo tačnu veličinu da ne bi bilo realokacija.
    let mut out = String::with_capacity(8 + topic.len() + 1 + message.len() + 1);
    out.push_str("MESSAGE ");
    out.push_str(topic);
    out.push(' ');
    out.push_str(message);
    out.push('\n');
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_subscribe_and_unsubscribe() {
        assert_eq!(parse_line("SUBSCRIBE sport"), Ok(Command::Subscribe("sport")));
        assert_eq!(parse_line("unsubscribe sport"), Ok(Command::Unsubscribe("sport")));
        assert_eq!(parse_line("SUBSCRIBE sport\r"), Ok(Command::Subscribe("sport")));
    }

    #[test]
    fn publish_message_keeps_spaces() {
        assert_eq!(
            parse_line("PUBLISH sport Zvezda je pobedila 3:1"),
            Ok(Command::Publish { topic: "sport", message: "Zvezda je pobedila 3:1" })
        );
        assert_eq!(
            parse_line("PUBLISH sport "),
            Ok(Command::Publish { topic: "sport", message: "" })
        );
    }

    #[test]
    fn reports_errors() {
        assert_eq!(parse_line(""), Err(ParseError::Empty));
        assert_eq!(parse_line("HELLO"), Err(ParseError::UnknownCommand));
        assert_eq!(parse_line("SUBSCRIBE"), Err(ParseError::MissingTopic));
        assert_eq!(parse_line("SUBSCRIBE a b"), Err(ParseError::InvalidTopic));
        assert_eq!(parse_line("PUBLISH"), Err(ParseError::MissingTopic));
        assert_eq!(parse_line("PUBLISH  poruka"), Err(ParseError::MissingTopic));
        assert_eq!(parse_line("PUBLISH sport"), Err(ParseError::MissingMessage));
    }

    #[test]
    fn formats_message() {
        assert_eq!(format_message("sport", "a b"), "MESSAGE sport a b\n");
    }
}
