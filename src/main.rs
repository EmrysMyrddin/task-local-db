use actix_web::{
    middleware::from_fn,
    web::{self},
    App, HttpResponse, HttpServer, Responder,
};
use auto_transactions::{commit, new_client, rollback};
use dotenv::dotenv;
use itertools::Itertools;
use serde::Serialize;
use sqlx::postgres::Postgres;
use sqlx::Pool;
use std::ops::DerefMut;

mod auto_transactions;

struct AppContext {
    pool: Pool<Postgres>,
}

#[derive(Serialize, Debug, Clone)]
struct User {
    id: i32,
    name: Option<String>,
}

#[actix_web::get("/commit")]
async fn commit_route(ctx: web::Data<AppContext>) -> impl Responder {
    println!(
        "{:?}",
        q!(execute, "INSERT INTO test(name) VALUES('Coucou')").await
    );

    commit().await.expect("Failed to commit");
    new_client(&ctx.pool)
        .await
        .expect("new client to verify list of users after commit");

    HttpResponse::Ok().json(
        q_as!(User, fetch_all, "SELECT * FROM test")
            .await
            .expect("list of users"),
    )
}

#[actix_web::get("/rollback")]
async fn rollback_route(ctx: web::Data<AppContext>) -> impl Responder {
    println!(
        "{:?}",
        q!(execute, "INSERT INTO test(name) VALUES('Coucou')").await
    );

    rollback().await.expect("Failed to rollback");
    new_client(&ctx.pool)
        .await
        .expect("new client to verify list of users after rollback");

    HttpResponse::Ok().json(
        q_as!(User, fetch_all, "SELECT * FROM test")
            .await
            .expect("list of users"),
    )
}

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    dotenv().ok();
    let pool = Pool::<Postgres>::connect(
        std::env::var("DATABASE_URL")
            .expect("Missing DATABASE_URL env variable")
            .as_str(),
    )
    .await
    .expect("database to be accessible");
    let app_context = web::Data::new(AppContext { pool });

    let server = HttpServer::new(move || {
        App::new()
            .app_data(app_context.clone())
            .wrap(from_fn(auto_transactions::middleware))
            .service(commit_route)
            .service(rollback_route)
    })
    .bind(("127.0.0.1", 8080))
    .expect("server must be created");

    println!(
        "🚀 Starting listening to:\n{}",
        server
            .addrs_with_scheme()
            .iter()
            .map(|(addr, scheme)| format!("\t- {scheme}://{addr}"))
            .join("\n")
    );
    server.run().await
}
