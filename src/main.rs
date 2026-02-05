use clap::Parser;
use std::path::PathBuf;

#[derive(Parser, Debug)]
#[command(
    name = "dts-parquet",
    about = "Convert DTS XML log files to Parquet (ZSTD level 22)"
)]
struct Cli {
    /// Input XML file path
    #[arg(short, long)]
    input: PathBuf,

    /// Well name token to embed in output filename (provided from CLI)
    #[arg(short, long)]
    well: String,

    /// Output directory (default: current directory)
    #[arg(short, long, default_value = ".")]
    out_dir: PathBuf,
}

fn main() {
    let cli = Cli::parse();

    println!("{:?}", &cli.out_dir);
    println!("{:?}", &cli.well);
    println!("{:?}", &cli.input);
}
