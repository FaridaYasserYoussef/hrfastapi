from sqlalchemy import Column, Integer, String, ForeignKey, DateTime, Float, Boolean
from sqlalchemy.orm import relationship
from database import Base
from sqlalchemy.sql import func

class Chat(Base):
    __tablename__ = "chats"

    id = Column(Integer, primary_key= True, index = True)
    title = Column(String, default= "New Chat")
    job_description = Column(String, nullable= True)
    jd_generation_prompt = Column(String,nullable= True)
    rubric = Column(String, nullable= True)
    # total_points_in_rubric = Column(Integer, index = True, nullable= True)
    greater_than_accept = Column(Integer, default= 70)
    border_line = Column(Integer, default= 50)
    # border_line_end = Column(Integer, default=69)
    less_than_reject = Column(Integer, default= 50)
    date_created = Column(DateTime, index= True, default= func.now())
    resumes = relationship("Resume", back_populates= "chat")
    batch = relationship("Batch", back_populates= "chat", uselist=False)

class Resume(Base):
    __tablename__ = "resumes"
    id = Column(Integer, primary_key= True, index= True, autoincrement=True)
    title = Column(String)
    file_path = Column(String)
    chat_id = Column(Integer, ForeignKey("chats.id"))
    report_md = Column(String, default= "")
    chat = relationship("Chat", back_populates= "resumes")

class Batch(Base):
    __tablename__ = "batches"
    id = Column(Integer, primary_key = True, index=True, autoincrement= True)
    number_of_items = Column(Integer)
    chat_id = Column(Integer, ForeignKey("chats.id"))
    chat = relationship("Chat", back_populates= "batch")
    has_fails = Column(Boolean, default=False, nullable=False)
    batch_items = relationship("BatchItem", back_populates="batch")
    


class BatchItem(Base):
    __tablename__ = "batch_items"
    id = Column(Integer, primary_key = True, index=True, autoincrement= True)
    batch_id = Column(Integer, ForeignKey("batches.id"))
    md_report = Column(String, default= "")
    md_report_short = Column(String, default= "")
    candidate_name = Column(String, default= "")
    score = Column(Float, default=0.0)
    decision = Column(String, default= "")
    summary = Column(String, default= "")
    tokens = Column(Integer, default = 0)
    resume_file_path = Column(String)
    batch = relationship("Batch", back_populates= "batch_items")


class Jobs(Base):
    __tablename__ = "jobs"
    id = Column(Integer, primary_key = True, index=True, autoincrement= True)
    batch_item_id = Column(Integer, ForeignKey("batch_items.id"))
    chat_id = Column(Integer, ForeignKey("chats.id"), nullable= True)
    percentage = Column(Integer, default= 0)
    state_message = Column(String, default= "Starting")
    failure_reason = Column(String, nullable= True)
    original_file_name = Column(String)



class ActiveBatchStates(Base):
    __tablename__  = "active_batch_states"
    id = Column(Integer, primary_key = True, index=True, autoincrement= True)
    chat_id = Column(Integer, ForeignKey("chats.id"))
    state_message = Column(String, default= "uploading")


class ValidatingJobs(Base):
    __tablename__ = "validating_jobs"
    id = Column(Integer, primary_key = True, index=True, autoincrement= True)
    chat_id = Column(Integer, ForeignKey("chats.id"), nullable= True)
    state_message = Column(String, default= "Validating")
    failure_reason = Column(String, nullable= True)
    original_file_name = Column(String)



class GeneratingJobs(Base):
    __tablename__ = "generating_jobs"
    id = Column(Integer, primary_key = True, index=True, autoincrement= True)
    chat_id = Column(Integer, ForeignKey("chats.id"), nullable= True)
    state_message = Column(String, default= "Generating")
    failure_reason = Column(String, nullable= True)
    original_file_name = Column(String)

