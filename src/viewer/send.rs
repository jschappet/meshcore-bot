use actix_web::{web, HttpResponse, Scope};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub channel: Option<u8>,
    pub public_key: Option<String>,
    pub text: String,
}

#[derive(Serialize)]
pub struct Job {
    pub id: u64,
    #[serde(skip)]
    pub request: Request,
    pub status: String,
}

#[derive(Default)]
pub struct Outbox {
    next_id: u64,
    pub jobs: VecDeque<Job>,
}

impl Outbox {
    pub fn take(&mut self) -> Option<(u64, Request)> {
        let job = self.jobs.iter_mut().find(|job| job.status == "Queued")?;
        job.status = "Sending".into();
        Some((job.id, job.request.clone()))
    }
    pub fn finish(&mut self, id: u64, status: String) {
        if let Some(job) = self.jobs.iter_mut().find(|job| job.id == id) {
            job.status = status;
        }
    }
}

pub fn scope() -> Scope {
    web::scope("/send")
        .route("", web::post().to(enqueue))
        .route("/{id}", web::get().to(status))
}

fn validate(request: &Request) -> bool {
    let recipient = match (&request.public_key, request.channel) {
        (None, Some(_)) => true,
        (Some(key), None) => key.len() == 64 && key.bytes().all(|b| b.is_ascii_hexdigit()),
        _ => false,
    };
    recipient
        && !request.text.trim().is_empty()
        && request.text.len() <= 100
        && !request.text.contains('\0')
}

async fn enqueue(
    state: web::Data<super::ViewerState>,
    request: web::Json<Request>,
) -> HttpResponse {
    if !validate(&request) {
        return HttpResponse::BadRequest()
            .body("Choose one channel or full recipient key and enter 1–100 UTF-8 bytes.");
    }
    if !matches!(*state.radio.lock().unwrap(), super::RadioStatus::Connected) {
        return HttpResponse::ServiceUnavailable().body("Radio is offline.");
    }
    let mut outbox = state.outbox.lock().unwrap();
    if outbox.jobs.len() >= 100 {
        if let Some(index) = outbox
            .jobs
            .iter()
            .position(|job| !matches!(job.status.as_str(), "Queued" | "Sending"))
        {
            outbox.jobs.remove(index);
        } else {
            return HttpResponse::TooManyRequests().body("Send queue is full.");
        }
    }
    outbox.next_id += 1;
    let id = outbox.next_id;
    outbox.jobs.push_back(Job {
        id,
        request: request.into_inner(),
        status: "Queued".into(),
    });
    HttpResponse::Accepted().json(serde_json::json!({"id":id}))
}

async fn status(state: web::Data<super::ViewerState>, id: web::Path<u64>) -> HttpResponse {
    let outbox = state.outbox.lock().unwrap();
    match outbox.jobs.iter().find(|job| job.id == *id) {
        Some(job) => HttpResponse::Ok().json(job),
        None => HttpResponse::NotFound().finish(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn validates_destinations_and_never_resends_taken_jobs() {
        let mut request = Request {
            channel: Some(0),
            public_key: None,
            text: "hello".into(),
        };
        assert!(validate(&request));
        request.public_key = Some("AB".repeat(32));
        assert!(!validate(&request));
        request.channel = None;
        assert!(validate(&request));
        let mut outbox = Outbox::default();
        outbox.jobs.push_back(Job {
            id: 1,
            request,
            status: "Queued".into(),
        });
        assert!(outbox.take().is_some());
        assert!(outbox.take().is_none());
        outbox.finish(1, "Outcome unknown".into());
        assert!(outbox.take().is_none());
    }
}
