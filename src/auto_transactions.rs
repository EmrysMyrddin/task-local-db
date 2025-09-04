use std::{ops::DerefMut, sync::Arc};

use actix_utils::future::{ready, Ready};
use actix_web::{
    body::MessageBody,
    dev::{ServiceRequest, ServiceResponse},
    middleware::Next,
    web, Error, FromRequest, HttpMessage,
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

#[derive(Clone, Debug)]
pub struct ClientContainer {
    pub client: Arc<Mutex<DBClient>>,
}

impl FromRequest for ClientContainer {
    type Error = Error;

    type Future = Ready<Result<Self, Error>>;

    fn from_request(
        req: &actix_web::HttpRequest,
        _payload: &mut actix_web::dev::Payload,
    ) -> Self::Future {
        ready(Ok(req
            .extensions()
            .get::<Self>()
            .expect("the auto-transaction middleware must be mounted")
            .to_owned()))
    }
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
macro_rules! q2 {
  ($client:ident, $f:ident, $sql:expr $(,$a:expr)*) => {
      async {
          let mut db_client = $client.lock().await;
          let db_client = db_client.deref_mut();
          match db_client {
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

pub async fn commit(_: Arc<Mutex<DBClient>>) -> Result<(), DBError> {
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

pub async fn commit2(client: Arc<Mutex<DBClient>>) -> Result<(), DBError> {
    let mut client = client.lock().await;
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
    let ctx = req.app_data::<web::Data<AppContext>>().unwrap().get_ref();
    let tr = ctx.pool.begin().await.unwrap();
    req.extensions_mut().insert(tr);
    next.call(req).await
    // DB.scope(Arc::new(Mutex::new(DBClient::Client(tr))), async move {
    //     next.call(req).await
    // })
    // .await
}
