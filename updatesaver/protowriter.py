# Copyright (C) 2026  Fabio Mazza
# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at https://mozilla.org/MPL/2.0/.
import struct
import gzip
from warnings import warn
from typing_extensions import Iterable, final

def write_proto_message(file, proto_message):
    """Serializza e appende un singolo messaggio Protobuf."""
    # 1. Serializza il messaggio in bytes

    data = proto_message.SerializeToString()
    
    # 2. Crea un prefisso di 4 byte (Intero senza segno, Big-Endian) 
    # che indica la lunghezza esatta del messaggio
    length_prefix = struct.pack('>I', len(data))
    
    # 3. Scrivi il prefisso seguito dal payload
    file.write(length_prefix + data)

@final
class CompressedProtobufWriter:
    def __init__(self, filename, append:bool = False):
        # Apriamo il file compresso in modalità 'Append Binary'
        self.filename = filename
        self.mode_append = append
        self.file = gzip.open(filename, "ab" if append else 'wb', compresslevel=2)

    def write(self, proto_message):
        if not self.mode_append:
            warn("Writing a single message but not in append mode!")
        write_proto_message(self.file,proto_message)
    
    def write_messages(self, messages: Iterable):
        for m in messages:
            write_proto_message(self.file, m)

    def close(self):
        self.file.close()

class CompressedProtobufReader:
    def __init__(self, filename, proto_class):
        # Apriamo il file compresso in modalità 'Read Binary'
        self.file = gzip.open(filename, 'rb')
        self.proto_class = proto_class

    def __iter__(self):
        return self

    def __next__(self):
        # 1. Leggi i 4 byte della lunghezza
        length_bytes = self.file.read(4)
        
        # Se non ci sono più dati, abbiamo finito di leggere il file
        if not length_bytes:
            raise StopIteration
            
        if len(length_bytes) < 4:
            raise EOFError("File troncato durante la lettura della lunghezza.")

        # 2. Decodifica la lunghezza del messaggio
        msg_length = struct.unpack('>I', length_bytes)[0]

        # 3. Leggi esattamente `msg_length` byte per recuperare il payload
        data = self.file.read(msg_length)
        if len(data) != msg_length:
            raise EOFError("File troncato: payload incompleto.")

        # 4. Deserializza e restituisci l'oggetto Protobuf
        msg = self.proto_class()
        msg.ParseFromString(data)
        return msg

    def close(self):
        self.file.close()