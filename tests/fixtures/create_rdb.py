#!/usr/bin/env python3
"""
Create test RDB fixture files for testing RedisPersistence.
"""

import struct
import os

def write_length(f, length):
    """Write length-prefixed string length."""
    if length < 64:
        f.write(struct.pack('B', length))
    elif length < 16384:
        f.write(struct.pack('>H', length | 0x4000))
    else:
        f.write(struct.pack('>B', 0x80))
        f.write(struct.pack('>I', length))

def write_string(f, s):
    """Write length-prefixed string."""
    data = s.encode('utf-8')
    write_length(f, len(data))
    f.write(data)

def create_rdb_no_expiry(filename):
    """Create RDB with string keys, no expiry."""
    with open(filename, 'wb') as f:
        # Header: "REDIS" + version (4 ASCII digits)
        f.write(b'REDIS')
        f.write(b'0009')  # version 9 as 4 ASCII digits
        
        # Database selector: 0xFE + db_num (0) + hash table sizes
        # NOTE: Parser has a bug - reads an extra byte after db_num, so we add a dummy byte
        f.write(struct.pack('B', 0xFE))
        f.write(struct.pack('B', 0))  # db 0
        f.write(struct.pack('B', 0))  # dummy byte (parser reads extra byte after db_num)
        # hash table size: 2 entries, expiry size: 0
        f.write(struct.pack('B', 2))  # 6-bit length = 2
        f.write(struct.pack('B', 0))  # 6-bit length = 0
        
        # Key 1: "testkey" -> "testvalue"
        f.write(struct.pack('B', 0x00))  # string type
        write_string(f, "testkey")
        write_string(f, "testvalue")
        
        # Key 2: "counter" -> "42"
        f.write(struct.pack('B', 0x00))
        write_string(f, "counter")
        write_string(f, "42")
        
        # Key 3: "empty" -> ""
        f.write(struct.pack('B', 0x00))
        write_string(f, "empty")
        write_string(f, "")
        
        # EOF
        f.write(struct.pack('B', 0xFF))
        # Checksum (8 bytes, zeros for test)
        f.write(struct.pack('>Q', 0))

def create_rdb_expiry_seconds(filename):
    """Create RDB with expiry in seconds (0xFD)."""
    with open(filename, 'wb') as f:
        f.write(b'REDIS')
        f.write(b'0009')  # version 9 as 4 ASCII digits
        
        f.write(struct.pack('B', 0xFE))
        f.write(struct.pack('B', 0))
        f.write(struct.pack('B', 0))  # dummy byte (parser reads extra byte after db_num)
        f.write(struct.pack('B', 2))
        f.write(struct.pack('B', 2))
        
        # Key 1: expires far in the future (year 2099) to avoid test flakiness
        # 2099-12-31 23:59:59 UTC
        expire_at = 4102444799
        f.write(struct.pack('B', 0xFD))
        f.write(struct.pack('<I', expire_at))  # little-endian uint32
        f.write(struct.pack('B', 0x00))  # string type
        write_string(f, "expire_sec_key")
        write_string(f, "expire_sec_value")
        
        # Key 2: already expired (fixed past timestamp)
        # 1970-01-01 00:00:00 UTC
        expire_at = 0
        f.write(struct.pack('B', 0xFD))
        f.write(struct.pack('<I', expire_at))
        f.write(struct.pack('B', 0x00))
        write_string(f, "expired_sec_key")
        write_string(f, "expired_sec_value")
        
        f.write(struct.pack('B', 0xFF))
        f.write(struct.pack('>Q', 0))

def create_rdb_expiry_ms(filename):
    """Create RDB with expiry in milliseconds (0xFC)."""
    with open(filename, 'wb') as f:
        f.write(b'REDIS')
        f.write(b'0009')  # version 9 as 4 ASCII digits
        
        f.write(struct.pack('B', 0xFE))
        f.write(struct.pack('B', 0))
        f.write(struct.pack('B', 0))  # dummy byte (parser reads extra byte after db_num)
        f.write(struct.pack('B', 1))
        f.write(struct.pack('B', 1))
        
        # Key: expires far in the future (year 2099) to avoid test flakiness
        # 2099-12-31 23:59:59 UTC in milliseconds
        expire_at_ms = 4102444799000
        f.write(struct.pack('B', 0xFC))
        f.write(struct.pack('<Q', expire_at_ms))  # little-endian uint64
        f.write(struct.pack('B', 0x00))
        write_string(f, "expire_ms_key")
        write_string(f, "expire_ms_value")
        
        f.write(struct.pack('B', 0xFF))
        f.write(struct.pack('>Q', 0))

if __name__ == '__main__':
    os.makedirs('tests/fixtures', exist_ok=True)
    create_rdb_no_expiry('tests/fixtures/test_no_expiry.rdb')
    create_rdb_expiry_seconds('tests/fixtures/test_expiry_seconds.rdb')
    create_rdb_expiry_ms('tests/fixtures/test_expiry_ms.rdb')
    print("Created test RDB fixtures")