//! List or stream a member from a local archive.

use std::io;
use zstar::Archive;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let path = args.next().ok_or("usage: local_file ARCHIVE [MEMBER]")?;
    let archive = Archive::from_path(path)?;
    if let Some(name) = args.next() {
        io::copy(&mut archive.by_name(&name)?, &mut io::stdout().lock())?;
    } else {
        for member in archive.entries() {
            println!("{}", member?.path());
        }
    }
    Ok(())
}
