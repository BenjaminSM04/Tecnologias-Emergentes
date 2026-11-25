"""Pruebas basicas de la API. Ejecutar: pytest -q"""
from fastapi.testclient import TestClient

from api.app.main import app

client = TestClient(app)


def test_health():
    r = client.get("/health")
    assert r.status_code == 200
    assert r.json()["data"] and r.json()["model"]


def test_summary_has_min_records():
    data = client.get("/api/stats/summary").json()
    assert data["total_titles"] >= 3000
    assert data["movies"] + data["tv_shows"] == data["total_titles"]


def test_titles_search_and_pagination():
    data = client.get("/api/titles", params={"type": "Movie", "size": 5}).json()
    assert len(data["items"]) == 5
    assert all(t["type"] == "Movie" for t in data["items"])


def test_predict_kids_content():
    payload = {
        "description": "Cute animated puppies learn about friendship and sharing in a colorful town.",
        "listed_in": "Kids' TV",
        "type": "TV Show",
        "release_year": 2019,
        "duration_value": 1,
    }
    r = client.post("/api/predict", json=payload)
    assert r.status_code == 200
    body = r.json()
    assert body["audience"] == "Ninos"
    assert abs(sum(body["probabilities"].values()) - 1) < 1e-3


def test_predict_validation():
    assert client.post("/api/predict", json={"description": "x"}).status_code == 422
