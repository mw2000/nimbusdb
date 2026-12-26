//! `nimbusdb-bench [ROUNDS] [KEYS] [VALUE BYTES,...] [ENGINE,...] [GROUP,...]`

use nimbusdb_bench::{Kind, Result, Suite};

#[expect(clippy::print_stdout, reason = "this is the report")]
fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if let [command, engine, group, dir, keys, value] = &args[..]
        && command == "child"
    {
        return Suite::child(engine, group, dir.as_ref(), keys.parse()?, value.parse()?);
    }
    let arg = |i: usize, default: &str| args.get(i).map_or(default.to_owned(), Clone::clone);
    let (rounds, keys) = (arg(0, "3").parse()?, arg(1, "1000000").parse()?);
    let engines = arg(3, "nimbusdb,before,rocksdb,lmdb,redb");
    let kinds: Vec<Kind> =
        Kind::ALL.into_iter().filter(|kind| engines.split(',').any(|e| e == kind.name())).collect();
    let groups = arg(4, &Suite::GROUPS.join(","));
    let groups: Vec<&str> = groups.split(',').collect();
    for value in arg(2, "16,128,1024").split(',') {
        let mut suite = Suite::default();
        suite.run(&kinds, &groups, keys, value.parse()?, rounds)?;
        println!("\n{keys} keys, {value}-byte values, median of {rounds}\n");
        suite.print(&kinds);
    }
    Ok(())
}
