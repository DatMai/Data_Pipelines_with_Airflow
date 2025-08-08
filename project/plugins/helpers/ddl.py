
create_tables_sql ="""
CREATE OR REPLACE TABLE staging_events (
    artist VARCHAR(255),
    auth VARCHAR(50),
    firstName VARCHAR(255),
    gender VARCHAR(1),
    itemInSession INT,
    lastName VARCHAR(255),
    length DECIMAL(10, 5),
    level VARCHAR(10),
    location VARCHAR(255),
    method VARCHAR(10),
    page VARCHAR(50),
    registration BIGINT,
    sessionId INT,
    song VARCHAR(255),
    status INT,
    ts TIMESTAMP,
    userAgent VARCHAR(1024),
    userId INT
);

CREATE OR REPLACE TABLE staging_songs (
    song_id VARCHAR(255),
    num_songs INT,
    artist_id VARCHAR(255),
    artist_latitude DECIMAL(10, 7),
    artist_longitude DECIMAL(10, 7),
    artist_location VARCHAR(255),
    artist_name VARCHAR(255),
    title VARCHAR(255),
    duration DECIMAL(10, 5),
    year INT
);

CREATE OR REPLACE TABLE songplays (
    songplay_id INT IDENTITY(0,1) PRIMARY KEY,
    start_time TIMESTAMP NOT NULL,
    user_id INT NOT NULL,
    level VARCHAR(10),
    song_id VARCHAR(255) NOT NULL,
    artist_id VARCHAR(255) NOT NULL,
    session_id INT,
    location VARCHAR(255),
    user_agent VARCHAR(1024)
);

CREATE OR REPLACE TABLE users (
    user_id INT PRIMARY KEY,
    first_name VARCHAR(255),
    last_name VARCHAR(255),
    gender VARCHAR(1),
    level VARCHAR(10)
);

CREATE OR REPLACE TABLE songs (
    song_id VARCHAR(255) PRIMARY KEY,
    title VARCHAR(255),
    artist_id VARCHAR(255),
    year INT,
    duration DECIMAL(10, 5)
);

CREATE OR REPLACE TABLE artists (
    artist_id VARCHAR(255) PRIMARY KEY,
    name VARCHAR(255),
    location VARCHAR(255),
    latitude DECIMAL(10, 7),
    longitude DECIMAL(10, 7)
);

CREATE OR REPLACE TABLE time (
    start_time TIMESTAMP PRIMARY KEY,
    hour INT,
    day INT,
    week INT,
    month INT,
    year INT,
    weekday INT
);  
"""