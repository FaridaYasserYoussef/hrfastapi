class Cntxt:
    def __init__(self, ctype, source_document, page_number, id):
        self.ctype = ctype
        self.source_document = source_document
        self.page_number = page_number
        self.id = id
class ImageCntxt(Cntxt):
    def __init__(self, ctype, image_path, image_endpoint, source_document, page_number, id):
        super().__init__(ctype, source_document, page_number, id)
        self.image_path = image_path
        self.image_endpoint = image_endpoint

class TextCntxt(Cntxt):
    def __init__(self, ctype, text, source_document, page_number, id):
        super().__init__(ctype, source_document, page_number, id)
        self.text = text