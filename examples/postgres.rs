//! Local PostgreSQL demo. Only --install-trigger makes schema changes.
use axum::Router;
use deltasync::postgres::PgSource;
use sqlx::PgPool;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pool = PgPool::connect(&std::env::var("DATABASE_URL")?).await?;
    let source = PgSource::keyed(
        "parcels_changed",
        "SELECT id, status, priority FROM public.parcels",
        "priority",
        Some(100),
    )?;
    if std::env::args().nth(1).as_deref() == Some("--install-trigger") {
        source.install_trigger(&pool, "public", "parcels").await?;
        return Ok(());
    }
    let parcels = source.start(&pool).await?;
    let app = Router::new().route("/parcels", parcels.route());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:8099").await?;
    println!("Demo: ws://127.0.0.1:8099/parcels");
    axum::serve(listener, app).await?;
    Ok(())
}
