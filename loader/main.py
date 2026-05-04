import os
import json
import time
import logging
import requests
from neo4j import GraphDatabase

NEO4J_URI     = os.environ.get("NEO4J_URI",     "bolt://localhost:7687")
NEO4J_USER    = os.environ.get("NEO4J_USER",    "neo4j")
NEO4J_PASSWORD= os.environ.get("NEO4J_PASSWORD","test")
DATA_URL      = os.environ.get("DATA_URL",      "http://vmrum.isc.heia-fr.ch/files/test.jsonl")
MAX_NODES     = int(os.environ.get("MAX_NODES", "0"))
BATCH_SIZE    = int(os.environ.get("BATCH_SIZE","500"))
START_BYTE    = int(os.environ.get("START_BYTE", "0"))
CHUNK_BYTES   = 100 * 1024 * 1024  # 100 MB per HTTP request

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
log = logging.getLogger(__name__)


def wait_for_neo4j(driver, max_retries=36, delay=10):
    for i in range(max_retries):
        try:
            driver.verify_connectivity()
            log.info("Neo4j is ready!")
            return True
        except Exception:
            log.info(f"Waiting for Neo4j... attempt {i+1}/{max_retries}")
            time.sleep(delay)
    return False


def setup_constraints(driver):
    with driver.session() as session:
        session.run(
            "CREATE CONSTRAINT article_id IF NOT EXISTS "
            "FOR (a:Article) REQUIRE a._id IS UNIQUE"
        )
        session.run(
            "CREATE CONSTRAINT author_id IF NOT EXISTS "
            "FOR (a:Author) REQUIRE a._id IS UNIQUE"
        )
    log.info("Constraints and indexes are ready")


def flush(session, articles, authors, cites):
    session.run(
        """
        UNWIND $articles AS a
        MERGE (article:Article {_id: a._id})
        SET article.title = a.title
        """,
        articles=articles,
    )
    if authors:
        session.run(
            """
            UNWIND $authors AS au
            MERGE (author:Author {_id: au._id})
            SET author.name = au.name
            WITH author, au
            MATCH (article:Article {_id: au.article_id})
            MERGE (author)-[:AUTHORED]->(article)
            """,
            authors=authors,
        )
    if cites:
        session.run(
            """
            UNWIND $cites AS c
            MATCH (from:Article {_id: c.from_id})
            MERGE (to:Article {_id: c.to_id})
            MERGE (from)-[:CITES]->(to)
            """,
            cites=cites,
        )


def iter_lines_chunked(url, start_byte=0):
    """Download file in 100MB Range chunks to avoid long-running connection timeouts."""
    current_byte = start_byte
    leftover = b""

    while True:
        end_byte = current_byte + CHUNK_BYTES - 1
        headers = {"Range": f"bytes={current_byte}-{end_byte}"}

        while True:  # retry loop per chunk
            try:
                with requests.get(url, headers=headers, timeout=120) as resp:
                    if resp.status_code == 416:  # past end of file
                        if leftover.strip():
                            yield leftover.strip()
                        return

                    data = resp.content  # download entire chunk at once
                    lines = (leftover + data).split(b"\n")
                    leftover = lines[-1]

                    for line in lines[:-1]:
                        line = line.strip()
                        if line:
                            yield line

                    if resp.status_code == 200:
                        # server doesn't support Range, got full file
                        log.warning("Server returned full file (no Range support)")
                        if leftover.strip():
                            yield leftover.strip()
                        return

                    current_byte += len(data)
                    break  # chunk ok, move to next

            except Exception as e:
                log.warning(f"Chunk download failed at byte {current_byte}: {e}. Retrying in 15s...")
                time.sleep(15)


def load(driver):
    log.info("=" * 60)
    log.info("LOADING STARTED")
    log.info(f"Source URL : {DATA_URL}")
    log.info(f"MAX_NODES  : {MAX_NODES if MAX_NODES else 'unlimited'}")
    log.info(f"BATCH_SIZE : {BATCH_SIZE}")
    log.info(f"START_BYTE : {START_BYTE}")
    log.info("=" * 60)

    start_time = time.time()
    articles_batch, authors_batch, cites_batch = [], [], []
    records_done = 0

    with driver.session() as session:
        for raw_line in iter_lines_chunked(DATA_URL, start_byte=START_BYTE):
            try:
                record = json.loads(raw_line)
            except json.JSONDecodeError:
                continue

            article_id = record.get("id", "") or record.get("_id", "")
            if not article_id:
                continue

            articles_batch.append({
                "_id":   article_id,
                "title": record.get("title", ""),
            })
            for author in record.get("authors", []):
                aid = author.get("id", "") or author.get("_id", "")
                if aid:
                    authors_batch.append({
                        "_id":        aid,
                        "name":       author.get("name", ""),
                        "article_id": article_id,
                    })
            for ref_id in record.get("references", []):
                if ref_id:
                    cites_batch.append({
                        "from_id": article_id,
                        "to_id":   ref_id,
                    })

            if len(articles_batch) >= BATCH_SIZE:
                flush(session, articles_batch, authors_batch, cites_batch)
                records_done += len(articles_batch)
                articles_batch.clear()
                authors_batch.clear()
                cites_batch.clear()

                if records_done % 5000 == 0:
                    elapsed = time.time() - start_time
                    log.info(f"Progress: {records_done} records in {elapsed:.0f}s")

            if MAX_NODES > 0 and records_done >= MAX_NODES:
                log.info(f"Reached MAX_NODES limit ({MAX_NODES})")
                break

        if articles_batch:
            flush(session, articles_batch, authors_batch, cites_batch)
            records_done += len(articles_batch)

    elapsed = time.time() - start_time

    with driver.session() as session:
        n_articles = session.run("MATCH (a:Article) RETURN count(a) AS c").single()["c"]
        n_authors  = session.run("MATCH (a:Author)  RETURN count(a) AS c").single()["c"]

    log.info("=" * 60)
    log.info("LOADING COMPLETE")
    log.info(f"Articles loaded : {n_articles}")
    log.info(f"Authors loaded  : {n_authors}")
    log.info(f"Total nodes     : {n_articles + n_authors}")
    log.info(f"Loading time    : {elapsed:.2f} seconds")
    log.info("=" * 60)


def main():
    log.info("Connecting to Neo4j at " + NEO4J_URI)
    driver = GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASSWORD))

    if not wait_for_neo4j(driver):
        log.error("Cannot reach Neo4j after max retries — aborting.")
        driver.close()
        raise SystemExit(1)

    setup_constraints(driver)
    load(driver)
    driver.close()


if __name__ == "__main__":
    main()
