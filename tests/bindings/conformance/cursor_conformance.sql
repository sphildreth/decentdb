-- Shared cross-binding cursor conformance fixture.
CREATE TABLE teams (id INT64 PRIMARY KEY, name TEXT);
CREATE TABLE users (id INT64 PRIMARY KEY, name TEXT, team_id INT64);
INSERT INTO teams VALUES (1, 'alpha'), (2, 'beta');
INSERT INTO users VALUES (1, 'Ada', 1), (2, 'Grace', 2), (3, 'Linus', 1);
SELECT u.id, u.name FROM users u JOIN teams t ON t.id = u.team_id
WHERE u.id <= 3 ORDER BY u.id;
