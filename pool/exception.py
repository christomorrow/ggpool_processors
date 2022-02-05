class GGException(Exception):
    pass


class GGStatusException(GGException):

    def __init__(self, message: str, status: int):
        super().__init__(message)
        self.status = status

    def __str__(self):
        return f"Status: {self.status}. " + super().__str__()
