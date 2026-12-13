// Fixed 05:00 Moscow boundary. The first author predates admission. The last
// event lies exactly on the exclusive cutoff. The same file drives both stores.
pub const START: i64 = 1_728_007_200;
pub const CUTOFF: i64 = START + 31 * 86400;
pub const EVENTS: &[(i64, i64)] = &[
    (889401, START - 1),
    (889401, START),
    (889402, START),
    (889402, START + 1),
    (889402, START + 86400),
    (889403, START + 86399),
    (889403, START + 7 * 86400),
    (889404, START),
    (889404, START + 30 * 86400),
    (889405, CUTOFF),
];
pub const EXPECTED: &[(i64, i64)] = &[
    (889402, 20000),
    (889402, 20001),
    (889403, 20000),
    (889403, 20007),
    (889404, 20000),
    (889404, 20030),
];
