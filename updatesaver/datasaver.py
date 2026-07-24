

from threading import Lock

from typing import Generic, TypeVar

T = TypeVar("T")

class DataCollector(Generic[T]):
    def __init__(self, name:str, init:T) -> None:
        self.name:str  = name
        self.nwritten:int = 0
        self.lock = Lock()
        self.data:T = init

    def __repr__(self) -> str:
        return f"DataCollector({self.name}, nwritten: {self.nwritten})"

    def add_written(self,nadd:int):
        self.nwritten += nadd

    def set_written(self, nwritten:int):
        self.nwritten = nwritten
    
    def nwritten_equals(self, nels:int):
        return self.nwritten == nels

    def set_data(self, data: T):
        self.data = data
