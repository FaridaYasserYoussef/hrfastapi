from sqlalchemy import create_engine
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker
from dotenv import load_dotenv
import os


load_dotenv()

SQLALCHEMY_DATABASE_URL = os.getenv("DATABASE_URL")
engine = create_engine(SQLALCHEMY_DATABASE_URL,
    pool_pre_ping=True,   # check connection before using
    pool_recycle=300,     # recycle every 5 min to avoid Neon idle drops
    pool_timeout=30,      # wait max 30s for a new connection
    pool_size=5,          # adjust pool size to your app
    max_overflow=10       # extra connections for spikes           
                       )

SessionLocal = sessionmaker(autocommit = False, autoflush= False, bind= engine)

Base = declarative_base()

def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()