from pydantic import BaseModel
from datetime import datetime
from typing import List, Optional

class ResumeBase(BaseModel):
    title: str
    file_path: str
    report_md: Optional[str] = None

class ResumeCreate(ResumeBase):
    chat_id : int

class Resume(ResumeBase):
    id : int
    chat_id: int

    class Config:
        from_attributes = True

class ChatBase(BaseModel):
    title : str
    job_description: Optional[str] = None
    jd_generation_prompt: Optional[str] = None
    rubric: Optional[str] = None
    greater_than_accept: int
    border_line: int
    less_than_reject: int
    date_created: datetime

class ChatCreate(ChatBase):
    pass






class BatchItem(BaseModel):
    id: int
    batch_id: int
    md_report: str
    md_report_short: str
    candidate_name: Optional[str] = ""
    score: Optional[float] = 0.0
    decision: Optional[str] = ""
    summary: Optional[str] = ""
    tokens: Optional[int] = 0
    resume_file_path: Optional[str]

    class Config:
        from_attributes = True


class Batch(BaseModel):
    id: int
    number_of_items: int
    chat_id: int
    has_fails: bool
    batch_items: List[BatchItem] = []

    class Config:
        from_attributes = True

class Chat(ChatBase):
    id: int
    resumes: List[Resume] = []
    batch: Optional[Batch] = None
    activeBatchState: Optional[str] = None

    class Config:
        from_attributes = True


class ChatWithResumes(Chat):
    resumes: List[Resume]

class DeleteChatRequest(BaseModel):
    chat_id: int

class EditChatBorderLineEndRequest(BaseModel):
    chat_id: int
    border_line_end: int

class EditChatBorderLineStartRequest(BaseModel):
    chat_id: int
    border_line_start: int


class EditChatBorderLineRequest(BaseModel):
    chat_id: int
    border_line: int

class EditChatLessThanRejectRequest(BaseModel):
    chat_id: int
    less_than_reject: int

class EditChatGreaterThanAcceptRequest(BaseModel):
    chat_id: int
    greater_than_accept: int

class EditChatTitleRequest(BaseModel):
    chat_id: int
    title: str

class EditJobDescriptionRequest(BaseModel):
    edit_mode: bool
    chat_id: int
    job_description: str

class GenerateJobDescriptionRequest(BaseModel):
    edit_mode: bool
    chat_id: int
    jd_generation_prompt: str

class GenerateRubricRequest(BaseModel):
    edit_mode: bool
    chat_id: int

class GenerateRubricFromExcelRequest(BaseModel):
    edit_mode: bool
    chat_id: int
    file_path: str


class EditRubricRequest(BaseModel):
    chat_id: int
    rubric: str


class GenerateResumeReportRequest(BaseModel):
    chat_id: int
    title : str
    file_path : str
    resume_id : int
    edit_mode: bool

class ConvertMdToPdfRequest(BaseModel):
    markdown: str


class SetRubricToNullRequest(BaseModel):
    chat_id: int

class GetBatchStatusRequest(BaseModel):
    batch_job_id: str


class GetJobsStatusRequest(BaseModel):
    job_dicts: List[dict]


class TriggerPostProcessingRequest(BaseModel):
    chat_id: int
    batch_job_id: str
    original_file_names: List[str]

class ConvertMultipleMdsToPdfsRequest(BaseModel):
    batch_items: List[int]

class BatchRequest(BaseModel):
    chat_id: int


class DownloadBatchItemReport(BaseModel):
    batch_item_id: int