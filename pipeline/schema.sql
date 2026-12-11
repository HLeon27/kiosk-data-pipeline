-- Create database

DROP DATABASE IF EXISTS museum;
CREATE DATABASE museum;

\c museum;

-- Create tables for the museum database

CREATE TABLE request (
    request_id INT GENERATED ALWAYS AS IDENTITY,
    request_value INT NOT NULL CHECK(request_value IN (0, 1)),
    request_description VARCHAR(15) NOT NULL,
    PRIMARY KEY (request_id)
);

CREATE TABLE rating (
    rating_id INT GENERATED ALWAYS AS IDENTITY,
    rating_value INT NOT NULL CHECK(rating_value IN (-1, 0, 1, 2, 3, 4)),
    rating_description VARCHAR(15) NOT NULL,
    PRIMARY KEY (rating_id)
);

CREATE TABLE floor (
    floor_id INT GENERATED ALWAYS AS IDENTITY,
    floor_name VARCHAR(10) NOT NULL,
    PRIMARY KEY (floor_id)
);

CREATE TABLE department (
    department_id INT GENERATED ALWAYS AS IDENTITY,
    department_name VARCHAR(20) NOT NULL,
    PRIMARY KEY (department_id)
);

CREATE TABLE exhibition (
    exhibition_id INT GENERATED ALWAYS AS IDENTITY,
    exhibition_name VARCHAR(50) NOT NULL,
    exhibition_description VARCHAR(100) NOT NULL,
    exhibition_start_date DATE NOT NULL,
    floor_id INT NOT NULL,
    department_id INT NOT NULL,
    public_id VARCHAR(10) NOT NULL,
    PRIMARY KEY (exhibition_id),
    FOREIGN KEY (floor_id) REFERENCES floor(floor_id),
    FOREIGN KEY (department_id) REFERENCES department(department_id)
);

CREATE TABLE request_interaction (
    request_interaction_id INT GENERATED ALWAYS AS IDENTITY,
    exhibition_id INT NOT NULL,
    request_id INT NOT NULL,
    event_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP CHECK (event_at <= CURRENT_TIMESTAMP + INTERVAL '30 minutes'),
    PRIMARY KEY (request_interaction_id),
    FOREIGN KEY (exhibition_id) REFERENCES exhibition(exhibition_id),
    FOREIGN KEY (request_id) REFERENCES request(request_id),
    CONSTRAINT unique_request_interaction UNIQUE (exhibition_id, request_id, event_at)
);

CREATE TABLE rating_interaction (
    rating_interaction_id INT GENERATED ALWAYS AS IDENTITY,
    exhibition_id INT NOT NULL,
    rating_id INT NOT NULL,
    event_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP CHECK (event_at <= CURRENT_TIMESTAMP + INTERVAL '30 minutes'),
    PRIMARY KEY (rating_interaction_id),
    FOREIGN KEY (exhibition_id) REFERENCES exhibition(exhibition_id),
    FOREIGN KEY (rating_id) REFERENCES rating(rating_id),
    CONSTRAINT unique_rating_interaction UNIQUE (exhibition_id, rating_id, event_at)
);

-- Seed the master data

INSERT INTO request (
    request_value, request_description
) VALUES
(0, 'Assistance'),
(1, 'Emergency');

INSERT INTO rating (
    rating_value, rating_description
) VALUES
(0, 'Terrible'),
(1, 'Bad'),
(2, 'Neutral'),
(3, 'Good'),
(4, 'Amazing');

INSERT INTO floor (floor_name) 
VALUES 
('Vault'),
('1'),
('2'),
('3');

INSERT INTO department (department_name)
VALUES
('Entomology'),
('Geology'),
('Paleontology'),
('Zoology'),
('Ecology');

INSERT INTO exhibition (
    exhibition_name,
    exhibition_description, 
    exhibition_start_date,
    floor_id,
    department_id,
    public_id
) VALUES
('Adaptation','How insect evolution has kept pace with an industrialised world', '2019-07-01', (SELECT floor_id FROM floor WHERE floor_name = 'Vault'), (SELECT department_id FROM department WHERE department_name = 'Entomology'), 'EXH_01'),
('Measureless to Man', 'An immersive 3D experience: delve deep into a previously-inaccessible cave system.', '2021-08-23', (SELECT floor_id FROM floor WHERE floor_name = '1'), (SELECT department_id FROM department WHERE department_name = 'Geology'), 'EXH_00'),
('Thunder Lizards', 'How new research is making scientists rethink what dinosaurs really looked like.', '2023-02-01', (SELECT floor_id FROM floor WHERE floor_name = '1'), (SELECT department_id FROM department WHERE department_name = 'Paleontology'), 'EXH_05'),
('The Crenshaw Collection', 'An exhibition of 18th Century watercolours, mostly focused on South American wildlife.', '2021-03-03', (SELECT floor_id FROM floor WHERE floor_name = '2'), (SELECT department_id FROM department WHERE department_name = 'Zoology'), 'EXH_02'),
('Our Polluted World', 'A hard-hitting exploration of humanity''s impact on the environment.', '2022-05-15', (SELECT floor_id FROM floor WHERE floor_name = '3'), (SELECT department_id FROM department WHERE department_name = 'Ecology'), 'EXH_04'),
('Cetacean Sensations', 'Whales: from ancient myth to critically endangered.', '2019-07-01', (SELECT floor_id FROM floor WHERE floor_name = '1'), (SELECT department_id FROM department WHERE department_name = 'Zoology'), 'EXH_03');

-- Index columns
CREATE INDEX idx_request_interaction_exhibition_id ON request_interaction(exhibition_id);
CREATE INDEX idx_rating_interaction_exhibition_id ON rating_interaction(exhibition_id);
