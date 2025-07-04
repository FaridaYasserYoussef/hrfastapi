class Cntxt:
    def __init__(self, ctype):
        self.ctype = ctype
    
class ImageCntxt(Cntxt):
    def __init__(self, ctype, image_path, image_endpoint):
        super().__init__(ctype)
        self.image_path = image_path
        self.image_endpoint = image_endpoint

class TextCntxt(Cntxt):
    def __init__(self, ctype, text):
        super().__init__(ctype)
        self.text = text