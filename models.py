from sqlalchemy import Column, Integer, String, ForeignKey, DateTime
from sqlalchemy.orm import relationship
from database import Base
from sqlalchemy.sql import func

class Chat(Base):
    __tablename__ = "chats"

    id = Column(Integer, primary_key= True, index = True)
    title = Column(String, default= "New Chat")
    job_description = Column(String, index = True, nullable= True)
    jd_generation_prompt = Column(String, nullable= True)
    rubric = Column(String, index = True, nullable= True)
    # total_points_in_rubric = Column(Integer, index = True, nullable= True)
    greater_than_accept = Column(Integer, default= 70)
    border_line = Column(Integer, default= 50)
    # border_line_end = Column(Integer, default=69)
    less_than_reject = Column(Integer, default= 50)
    date_created = Column(DateTime, index= True, default= func.now())
    resumes = relationship("Resume", back_populates= "chat")

class Resume(Base):
    __tablename__ = "resumes"
    id = Column(Integer, primary_key= True, index= True, autoincrement=True)
    title = Column(String)
    file_path = Column(String)
    chat_id = Column(Integer, ForeignKey("chats.id"))
    report_md = Column(String, default= "")
    chat = relationship("Chat", back_populates= "resumes")



