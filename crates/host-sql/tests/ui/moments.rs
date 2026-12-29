//! Dates and times.

use super::*;

const MOMENTS: &str = "(VALUES (1, TIMESTAMP '2024-02-29 00:00:00'), (2, TIMESTAMP '1969-12-31 23:59:59.5'), \
    (3, TIMESTAMP '2023-01-01 12:34:56.789012'), (4, TIMESTAMP '2024-12-30 13:00:00.000001'), (5, NULL), \
    (6, TIMESTAMP '2021-01-03 11:59:59'), (7, TIMESTAMP '2020-12-31 21:00:00')) v(i, t)";

const DAYS: &str = "(VALUES (1, DATE '0044-03-15'), (2, DATE '1582-10-15'), (3, DATE '1900-03-01'), \
    (4, DATE '2000-02-29'), (5, DATE '1999-12-31'), (6, DATE '2016-01-03'), (7, DATE '2015-12-31'), (8, NULL)) v(i, t)";

#[test]
fn parts_of_moments() {
    const PARTS: [&str; 10] =
        ["year", "month", "day", "hour", "minute", "second", "quarter", "week", "dayofweek", "dayofyear"];
    let mut all: Vec<String> =
        PARTS.iter().flat_map(|part| [MOMENTS, DAYS].map(|of| format!("SELECT i, {part}(t) FROM {of}"))).collect();
    all.push(format!("SELECT year(t) AS y, count(*) FROM {MOMENTS} GROUP BY year(t)"));
    run(check(&all.iter().map(|sql| (&**sql, Its, Its)).collect::<Vec<_>>()));
}

#[test]
fn moments_as_text() {
    let mut all = Vec::new();
    for code in "abcdfghjmnpuwxyzABGHIMSTUVWXYZ".chars() {
        all.extend([MOMENTS, DAYS].map(|of| format!("SELECT i, strftime(t, '<%{code}>') FROM {of}")));
    }
    for code in "dmyHIMSj".chars() {
        all.push(format!("SELECT i, strftime(t, '%-{code}') FROM {MOMENTS}"));
    }
    all.push(format!("SELECT i, strftime(t, 'é%Y/%m %% %d') FROM {MOMENTS}"));
    all.push("SELECT strftime(DATE '2024-01-01', NULL)".to_owned());
    run(check(&all.iter().map(|sql| (&**sql, Its, Its)).collect::<Vec<_>>()));
    run(async {
        let mut client = joined(&serving([]), &[]).await;
        for (format, says) in [("%e", "%e"), ("%-Y", "%-Y"), ("a%", "%"), ("", "empty")] {
            ask(&mut client, (0, 1), OP_QUERY, &format!("SELECT strftime(DATE '2024-01-01', '{format}')"));
            let (_, message) = answer(&mut client, (0, 1)).await.map(|_| ()).unwrap_err();
            assert!(message.contains(says), "{format}: {message}");
        }
    });
}
