use std::{ops::DerefMut, sync::Arc};

use actix_web::{
    body::MessageBody,
    dev::{ServiceRequest, ServiceResponse},
    middleware::Next,
    web, Error,
};
use sqlx::{Pool, Postgres, Transaction};
use tokio::sync::Mutex;

use crate::AppContext;

tokio::task_local! {
  pub static DB: Arc<Mutex<DBClient>>
}

#[derive(Debug)]
pub enum DBClient {
    Committed,
    RolledBack,
    Client(Transaction<'static, Postgres>),
}

#[derive(Debug)]
pub enum DBError {
    SQLError(#[allow(dead_code)] sqlx::Error),
    ClientCommitted,
    ClientRolledBack,
}

#[macro_export]
macro_rules! q {
  ($f:ident, $sql:expr $(,$a:expr)*) => {
      async {
          let db = $crate::auto_transactions::DB.get();
          let mut client = db.lock().await;
          let client = client.deref_mut();
          match client {
            $crate::auto_transactions::DBClient::Client(tx) => {
              sqlx::query!($sql, $($a)*).$f(&mut **tx).await.map_err(|err| $crate::auto_transactions::DBError::SQLError(err))
            },
            $crate::auto_transactions::DBClient::Committed => Err($crate::auto_transactions::DBError::ClientCommitted),
            $crate::auto_transactions::DBClient::RolledBack => Err($crate::auto_transactions::DBError::ClientRolledBack),
          }
      }
  };
}

#[macro_export]
macro_rules! q_as {
  ($t:ident, $f:ident, $sql:expr $(,$a:expr)*) => {
      async {
          let db = $crate::auto_transactions::DB.get();
          let mut client = db.lock().await;
          let client = client.deref_mut();
          match client {
            $crate::auto_transactions::DBClient::Client(tx) => {
              sqlx::query_as!($t, $sql, $($a)*).$f(&mut **tx).await.map_err(|err| $crate::auto_transactions::DBError::SQLError(err))
            },
            $crate::auto_transactions::DBClient::Committed => Err($crate::auto_transactions::DBError::ClientCommitted),
            $crate::auto_transactions::DBClient::RolledBack => Err($crate::auto_transactions::DBError::ClientRolledBack),
          }
      }
  };
}

pub async fn new_client(pool: &Pool<Postgres>) -> Result<(), ()> {
    let db = DB.get();
    let mut client = db.lock().await;
    let client_ref = client.deref_mut();

    if matches!(client_ref, DBClient::Client(_)) {
        return Err(());
    }

    let _ = std::mem::replace(client_ref, DBClient::Client(pool.begin().await.unwrap()));
    Ok(())
}

pub async fn commit() -> Result<(), DBError> {
    let db = DB.get();
    let mut client = db.lock().await;
    let client_ref = client.deref_mut();

    match client_ref {
        DBClient::Committed => Ok(()),
        DBClient::RolledBack => Err(DBError::ClientRolledBack),
        DBClient::Client(_) => {
            if let DBClient::Client(tx) = std::mem::replace(client_ref, DBClient::Committed) {
                tx.commit().await.map_err(|err| DBError::SQLError(err))
            } else {
                unreachable!("already checked in the match clause");
            }
        }
    }
}

pub async fn rollback() -> Result<(), DBError> {
    let db = DB.get();
    let mut client = db.lock().await;
    let client_ref = client.deref_mut();

    match client_ref {
        DBClient::RolledBack => Ok(()),
        DBClient::Committed => Err(DBError::ClientCommitted),
        DBClient::Client(_) => {
            if let DBClient::Client(tx) = std::mem::replace(client_ref, DBClient::RolledBack) {
                tx.rollback().await.map_err(|err| DBError::SQLError(err))
            } else {
                unreachable!("already checked in the match clause");
            }
        }
    }
}

pub async fn middleware(
    req: ServiceRequest,
    next: Next<impl MessageBody>,
) -> Result<ServiceResponse<impl MessageBody>, Error> {
    let AppContext { pool } = req.app_data::<web::Data<AppContext>>().unwrap().get_ref();
    let tr = pool.begin().await.unwrap();
    DB.scope(Arc::new(Mutex::new(DBClient::Client(tr))), async move {
        next.call(req).await
    })
    .await
}
