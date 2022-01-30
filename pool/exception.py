class GGException(Exception):
    pass


class GGMessageException(GGException):

    def __init__(self, message=""):
        self.message = message

    def __str__(self):
        return self.message


class GGHTTPException(GGMessageException):

    def __init__(self, message="", status=500):
        self.message = message
        self.status = status

    def __str__(self):
        return f"Status: {self.status}. " + super().__str__()


