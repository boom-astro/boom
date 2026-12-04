#![recursion_limit = "512"] // for large bson docs and CutoutStorage's s3 client
pub mod alert;
pub mod api;
pub mod catalogs;
pub mod conf;
pub mod enrichment;
pub mod filter;
pub mod gcn;
pub mod kafka;
pub mod milvus;
pub mod photometry;
pub mod scheduler;
pub mod tasks;
pub mod utils;
