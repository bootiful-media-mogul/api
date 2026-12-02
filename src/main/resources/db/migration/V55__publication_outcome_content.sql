-- the preview is one abbreviated line, good for a list but not for reading, copying, or
-- re-posting what went out. content is the whole thing, exactly as it was sent: the full
-- text of the tweet or the linkedin post, whitespace and all. null where the outcome has
-- nothing worth reading, and on the rows written before this column existed (for those
-- the api recovers it from the publication's context; see PublicationRowMapper).
alter table publication_outcome
    add column content text;
