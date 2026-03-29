# -*- coding: utf-8 -*-
"""
api/main.py
-----------
API REST securisee avec JWT
Expose les 4 datamarts depuis postgres-gold avec pagination

Usage :
  pip install fastapi uvicorn psycopg2-binary python-jose passlib
  uvicorn main:app --host 0.0.0.0 --port 8000 --reload

Endpoints :
  POST /auth/token                      → obtenir un token JWT
  GET  /datamarts/carrier-performance   → dm_carrier_performance
  GET  /datamarts/route-traffic         → dm_route_traffic
  GET  /datamarts/airport-activity      → dm_airport_activity
  GET  /datamarts/delay-analysis        → dm_delay_analysis
  GET  /health                          → statut API
"""

import os
import psycopg2
import psycopg2.extras
from datetime import datetime, timedelta
from typing import Optional, List, Any, Dict

import hashlib
from fastapi import FastAPI, Depends, HTTPException, status, Query
from fastapi.security import OAuth2PasswordBearer, OAuth2PasswordRequestForm
from fastapi.middleware.cors import CORSMiddleware
from jose import JWTError, jwt
from pydantic import BaseModel


# ─────────────────────────────────────────────
# Configuration
# ─────────────────────────────────────────────
SECRET_KEY  = os.getenv("SECRET_KEY", "aviation-data-platform-secret-key-2026")
ALGORITHM   = "HS256"
TOKEN_EXPIRE_MINUTES = 60

PG_HOST = os.getenv("PG_HOST", "localhost")
PG_PORT = int(os.getenv("PG_PORT", "5434"))   # 5434 = port expose postgres-gold
PG_DB   = os.getenv("PG_DB",   "gold")
PG_USER = os.getenv("PG_USER", "gold_user")
PG_PASS = os.getenv("PG_PASS", "gold_pass")

# Utilisateurs autorises — hash SHA256 (pas de dependance bcrypt)
# password "secret" → sha256
def hash_password(password: str) -> str:
    return hashlib.sha256(password.encode()).hexdigest()

USERS_DB = {
    "admin": {
        "username": "admin",
        "hashed_password": hash_password("secret"),
        "role": "admin"
    },
    "user": {
        "username": "user",
        "hashed_password": hash_password("secret"),
        "role": "viewer"
    }
}


# ─────────────────────────────────────────────
# App FastAPI
# ─────────────────────────────────────────────
app = FastAPI(
    title="Aviation Data Platform API",
    description="API REST securisee JWT pour les datamarts du trafic aerien",
    version="1.0.0"
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/auth/token")


# ─────────────────────────────────────────────
# Modeles Pydantic
# ─────────────────────────────────────────────
class Token(BaseModel):
    access_token: str
    token_type: str
    expires_in: int

class PaginatedResponse(BaseModel):
    data: List[Dict[str, Any]]
    page: int
    page_size: int
    total: int
    total_pages: int


# ─────────────────────────────────────────────
# Connexion PostgreSQL
# ─────────────────────────────────────────────
def get_db_connection():
    return psycopg2.connect(
        host=PG_HOST, port=PG_PORT,
        dbname=PG_DB, user=PG_USER, password=PG_PASS
    )

def query_table(table: str, page: int, page_size: int,
                filters: dict = None) -> PaginatedResponse:
    offset = (page - 1) * page_size

    where_clause = ""
    params = []
    if filters:
        conditions = []
        for k, v in filters.items():
            if v is not None:
                conditions.append(f"{k} = %s")
                params.append(v)
        if conditions:
            where_clause = "WHERE " + " AND ".join(conditions)

    conn = get_db_connection()
    try:
        cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

        # Total
        cur.execute(f"SELECT COUNT(*) FROM {table} {where_clause}", params)
        total = cur.fetchone()["count"]

        # Data avec pagination
        cur.execute(
            f"SELECT * FROM {table} {where_clause} "
            f"ORDER BY 1, 2 LIMIT %s OFFSET %s",
            params + [page_size, offset]
        )
        rows = [dict(r) for r in cur.fetchall()]
        cur.close()
    finally:
        conn.close()

    return PaginatedResponse(
        data=rows,
        page=page,
        page_size=page_size,
        total=total,
        total_pages=(total + page_size - 1) // page_size
    )


# ─────────────────────────────────────────────
# Authentification JWT
# ─────────────────────────────────────────────
def verify_password(plain: str, hashed: str) -> bool:
    return hashlib.sha256(plain.encode()).hexdigest() == hashed

def authenticate_user(username: str, password: str):
    user = USERS_DB.get(username)
    if not user or not verify_password(password, user["hashed_password"]):
        return None
    return user

def create_token(data: dict) -> str:
    payload = data.copy()
    payload["exp"] = datetime.utcnow() + timedelta(minutes=TOKEN_EXPIRE_MINUTES)
    return jwt.encode(payload, SECRET_KEY, algorithm=ALGORITHM)

async def get_current_user(token: str = Depends(oauth2_scheme)):
    credentials_exception = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Token invalide ou expire",
        headers={"WWW-Authenticate": "Bearer"},
    )
    try:
        payload = jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM])
        username = payload.get("sub")
        if username is None:
            raise credentials_exception
    except JWTError:
        raise credentials_exception

    user = USERS_DB.get(username)
    if user is None:
        raise credentials_exception
    return user


# ─────────────────────────────────────────────
# Endpoints
# ─────────────────────────────────────────────

@app.get("/health", tags=["Health"])
def health():
    """Verification de l'etat de l'API et de la connexion PostgreSQL."""
    try:
        conn = get_db_connection()
        cur  = conn.cursor()
        cur.execute("SELECT 1")
        conn.close()
        db_status = "connected"
    except Exception as e:
        db_status = f"error: {str(e)}"

    return {
        "status": "ok",
        "api_version": "1.0.0",
        "database": db_status,
        "timestamp": datetime.utcnow().isoformat()
    }


@app.post("/auth/token", response_model=Token, tags=["Auth"])
def login(form_data: OAuth2PasswordRequestForm = Depends()):
    """
    Obtenir un token JWT.

    - **username**: admin ou user
    - **password**: secret
    """
    user = authenticate_user(form_data.username, form_data.password)
    if not user:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Identifiants incorrects",
            headers={"WWW-Authenticate": "Bearer"},
        )
    token = create_token({"sub": user["username"], "role": user["role"]})
    return Token(
        access_token=token,
        token_type="bearer",
        expires_in=TOKEN_EXPIRE_MINUTES * 60
    )


@app.get("/datamarts/carrier-performance",
         response_model=PaginatedResponse, tags=["Datamarts"])
def get_carrier_performance(
    page:      int = Query(1,   ge=1,    description="Numero de page"),
    page_size: int = Query(50,  ge=1, le=500, description="Lignes par page"),
    year_month: Optional[str] = Query(None, description="Filtre mois ex: 2005-01"),
    carrier:    Optional[str] = Query(None, description="Filtre compagnie ex: WN"),
    current_user = Depends(get_current_user)
):
    """
    Performances mensuelles par compagnie aerienne.
    Retards moyens, taux d'annulation, ponctualite, classement.
    """
    filters = {}
    if year_month:
        filters["year_month"] = year_month
    if carrier:
        filters["unique_carrier"] = carrier.upper()
    return query_table("dm_carrier_performance", page, page_size, filters)


@app.get("/datamarts/route-traffic",
         response_model=PaginatedResponse, tags=["Datamarts"])
def get_route_traffic(
    page:      int = Query(1,   ge=1,    description="Numero de page"),
    page_size: int = Query(50,  ge=1, le=500, description="Lignes par page"),
    year_month: Optional[str] = Query(None, description="Filtre mois ex: 2005-01"),
    origin:     Optional[str] = Query(None, description="Filtre aeroport depart ex: LAX"),
    dest:       Optional[str] = Query(None, description="Filtre aeroport arrivee ex: JFK"),
    current_user = Depends(get_current_user)
):
    """
    Trafic et performances par route (paire origine-destination).
    Volume de vols, retards moyens, classement par trafic.
    """
    filters = {}
    if year_month:
        filters["year_month"] = year_month
    if origin:
        filters["origin_code"] = origin.upper()
    if dest:
        filters["dest_code"] = dest.upper()
    return query_table("dm_route_traffic", page, page_size, filters)


@app.get("/datamarts/airport-activity",
         response_model=PaginatedResponse, tags=["Datamarts"])
def get_airport_activity(
    page:      int = Query(1,   ge=1,    description="Numero de page"),
    page_size: int = Query(50,  ge=1, le=500, description="Lignes par page"),
    year_month: Optional[str] = Query(None, description="Filtre mois ex: 2005-01"),
    airport:    Optional[str] = Query(None, description="Filtre aeroport ex: ATL"),
    current_user = Depends(get_current_user)
):
    """
    Activite par aeroport : departs, arrivees, retards, classement hub.
    """
    filters = {}
    if year_month:
        filters["year_month"] = year_month
    if airport:
        filters["airport_code"] = airport.upper()
    return query_table("dm_airport_activity", page, page_size, filters)


@app.get("/datamarts/delay-analysis",
         response_model=PaginatedResponse, tags=["Datamarts"])
def get_delay_analysis(
    page:      int = Query(1,   ge=1,    description="Numero de page"),
    page_size: int = Query(50,  ge=1, le=500, description="Lignes par page"),
    year_month: Optional[str] = Query(None, description="Filtre mois ex: 2005-01"),
    carrier:    Optional[str] = Query(None, description="Filtre compagnie ex: WN"),
    current_user = Depends(get_current_user)
):
    """
    Analyse temporelle des retards par mois, jour, tranche horaire et compagnie.
    """
    filters = {}
    if year_month:
        filters["year_month"] = year_month
    if carrier:
        filters["carrier_code"] = carrier.upper()
    return query_table("dm_delay_analysis", page, page_size, filters)
