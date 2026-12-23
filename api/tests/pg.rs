//! Repository tests against a real Postgres (./postgres/test.sh starts a throwaway one).
//! Marked #[ignore] so that `cargo test` needs no infrastructure:
//!
//!     DATABASE_URL=postgresql://app:app@localhost:5432/catalog cargo test --test pg -- --ignored
//!
//! They check the real SQL: the NUMERIC <-> float8 cast, RETURNING, updated_at, etc.

use sd01_api::{
    error::ApiError,
    models::ProductIn,
    repo::{PgProductRepo, ProductRepo},
};
use sqlx::postgres::PgPoolOptions;

async fn repo() -> PgProductRepo {
    let url = std::env::var("DATABASE_URL").expect("DATABASE_URL for the Postgres tests");
    PgProductRepo::new(PgPoolOptions::new().max_connections(2).connect(&url).await.unwrap())
}

fn input(name: &str, price: f64) -> ProductIn {
    ProductIn { name: name.into(), description: "test pg".into(), price }
}

#[tokio::test]
#[ignore = "needs Postgres (DATABASE_URL)"]
async fn full_crud_against_postgres() {
    let repo = repo().await;

    let created = repo.create(&input("__test_pg__", 12.345)).await.unwrap();
    // NUMERIC(10,2) rounds to 2 decimals
    assert_eq!(created.price, 12.35);
    assert_eq!(created.created_at, created.updated_at);
    assert!(repo.list().await.unwrap().iter().any(|p| p.id == created.id));

    let updated = repo.update(created.id, &input("__test_pg__2", 99_999_999.99)).await.unwrap().unwrap();
    assert_eq!((updated.name.as_str(), updated.price), ("__test_pg__2", 99_999_999.99));
    assert!(updated.updated_at > created.updated_at);

    assert!(repo.delete(created.id).await.unwrap());
    assert!(!repo.delete(created.id).await.unwrap());
    assert!(repo.update(created.id, &input("x", 1.0)).await.unwrap().is_none());
}

#[tokio::test]
#[ignore = "needs Postgres (DATABASE_URL)"]
async fn table_constraints_become_422() {
    // Even when the API validation is bypassed, the database still protects itself
    let repo = repo().await;
    for (bad, constraint) in [
        (input("   ", 1.0), "products_name_not_blank"),
        (input("x", -1.0), "products_price_non_negative"),
        (input("x", 1e9), "numeric field overflow"),
    ] {
        let err = repo.create(&bad).await.unwrap_err();
        assert!(matches!(err, ApiError::Unprocessable(ref m) if m.contains(constraint)), "{err:?}");
        assert_eq!(err.status(), 422);
    }
}
