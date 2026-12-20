use go::errors::Error;

pub fn parse(s: &str) -> Result<ast::Node, Error> {
    ast::parse(&mut lexer::new_lexer(s))
}

pub fn special(b: u8) -> bool {
    lexer::special(b)
}
