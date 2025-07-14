class Cntxt:
    def __init__(self, ctype, query):
        self.ctype = ctype
        self.query = query
    
class ImageCntxt(Cntxt):
    def __init__(self, ctype, query, image_path, image_endpoint):
        super().__init__(ctype, query)
        self.image_path = image_path
        self.image_endpoint = image_endpoint

class TextCntxt(Cntxt):
    def __init__(self, ctype, query, text):
        super().__init__(ctype, query)
        self.text = text