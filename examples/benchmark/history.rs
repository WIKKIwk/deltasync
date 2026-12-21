//! Matched grouped history workload on the same 100k input as the flat feed.
use super::{PgPool, PgSource, ROWS, Value};

pub const EVENTS: usize = 10;
pub const OWNERS: usize = ROWS / EVENTS;

pub async fn setup(pool: &PgPool) -> PgSource {
    sqlx::raw_sql(&format!(
        "CREATE TABLE public.bench_orders(id bigint PRIMARY KEY, owner_id bigint NOT NULL, priority integer NOT NULL, status integer NOT NULL);
         INSERT INTO public.bench_orders SELECT n,(n-1)/{EVENTS}+1,n,0 FROM generate_series(1,{ROWS}) n;
         CREATE INDEX ON public.bench_orders(owner_id,priority,id);
         ANALYZE public.bench_orders;"
    )).execute(pool).await.unwrap();
    PgSource::new(
        "bench_changes",
        "SELECT e.owner_id AS id,
                jsonb_agg(to_jsonb(e) || jsonb_build_object('id', e.id::text, 'owner_id', e.owner_id::text)
                          ORDER BY e.priority, e.id) AS history
         FROM public.bench_orders e GROUP BY e.owner_id ORDER BY e.owner_id",
    ).unwrap()
}

pub fn owner(id: usize) -> usize {
    (id - 1) / EVENTS + 1
}

pub fn verify(events: &Value, group: usize, step: usize) {
    let rows = events.as_array().unwrap();
    assert_eq!(rows.len(), EVENTS);
    for (offset, row) in rows.iter().enumerate() {
        let id = (group - 1) * EVENTS + offset + 1;
        assert_eq!(row["id"], id.to_string());
        assert_eq!(row["owner_id"], group.to_string());
        assert_eq!(row["priority"], id);
        let expected = (1..=step)
            .rev()
            .find(|n| n * 7919 % ROWS + 1 == id)
            .unwrap_or(0);
        assert_eq!(row["status"], expected);
    }
}
