"""
Unit tests for BlobForge.

Run with: python -m pytest tests/ -v
Or: python -m unittest tests.test_blobforge -v
"""
import unittest
import tempfile
import os
from unittest.mock import Mock, MagicMock, patch

# Import modules under test
import sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from blobforge import cli as cli_module
from blobforge.utils import (
    sanitize_metadata_value, decode_metadata_value,
    sanitize_metadata, decode_metadata, safe_filename
)


class TestMetadataEncoding(unittest.TestCase):
    """Test S3 metadata encoding/decoding utilities."""
    
    def test_sanitize_ascii_string(self):
        """ASCII strings should remain mostly unchanged (URL-encoded)."""
        result = sanitize_metadata_value("hello.pdf")
        # Simple alphanumeric + dot should be encoded
        self.assertIsInstance(result, str)
        decoded = decode_metadata_value(result)
        self.assertEqual(decoded, "hello.pdf")
    
    def test_sanitize_unicode_apostrophe(self):
        """Unicode curly apostrophe should be encoded."""
        # This is the character that caused the original bug: U+2019 (')
        original = "Anna's Archive.pdf"
        encoded = sanitize_metadata_value(original)
        
        # Encoded should be ASCII-safe
        self.assertTrue(encoded.isascii())
        
        # Should decode back to original
        decoded = decode_metadata_value(encoded)
        self.assertEqual(decoded, original)
    
    def test_sanitize_various_unicode(self):
        """Various Unicode characters should be handled."""
        test_cases = [
            "Günter's Café.pdf",  # German umlaut and accent
            "日本語.pdf",  # Japanese
            "Привет.pdf",  # Cyrillic
            "🎉 Party.pdf",  # Emoji
            "naïve résumé.pdf",  # French accents
        ]
        
        for original in test_cases:
            with self.subTest(original=original):
                encoded = sanitize_metadata_value(original)
                self.assertTrue(encoded.isascii(), f"Encoded '{original}' should be ASCII")
                decoded = decode_metadata_value(encoded)
                self.assertEqual(decoded, original)
    
    def test_sanitize_empty_string(self):
        """Empty strings should be handled gracefully."""
        self.assertEqual(sanitize_metadata_value(""), "")
        self.assertEqual(decode_metadata_value(""), "")
    
    def test_sanitize_none(self):
        """None should be handled gracefully."""
        self.assertIsNone(sanitize_metadata_value(None))
        self.assertIsNone(decode_metadata_value(None))
    
    def test_sanitize_metadata_dict(self):
        """Full metadata dictionary should be sanitized."""
        original = {
            "original-name": "Anna's Archive.pdf",
            "tags": '["café", "naïve"]',
            "size": "12345"
        }
        
        sanitized = sanitize_metadata(original)
        
        # All values should be ASCII
        for key, value in sanitized.items():
            self.assertTrue(value.isascii(), f"Value for '{key}' should be ASCII")
        
        # Should decode back
        decoded = decode_metadata(sanitized)
        self.assertEqual(decoded["original-name"], "Anna's Archive.pdf")
    
    def test_sanitize_metadata_none(self):
        """None metadata should return None."""
        self.assertIsNone(sanitize_metadata(None))
        self.assertIsNone(decode_metadata(None))
    
    def test_decode_already_decoded_string(self):
        """Decoding an already-decoded string should be safe."""
        original = "simple.pdf"
        # Decoding a non-encoded string should return it unchanged
        decoded = decode_metadata_value(original)
        self.assertEqual(decoded, original)
    
    def test_safe_filename(self):
        """Test filename sanitization."""
        self.assertEqual(safe_filename("hello/world.pdf"), "hello_world.pdf")
        self.assertEqual(safe_filename("file:name.pdf"), "file_name.pdf")
        self.assertEqual(safe_filename("normal.pdf"), "normal.pdf")
        self.assertEqual(safe_filename(""), "")


class TestStaleDetection(unittest.TestCase):
    """Test stale job detection logic."""
    
    def test_stale_timeout_config(self):
        """Verify stale timeout is configured correctly."""
        from blobforge.config import get_stale_timeout_minutes
        # Default should be 15 minutes
        self.assertEqual(get_stale_timeout_minutes(), 15)
    
    def test_max_retries_config(self):
        """Verify max retries is configured correctly."""
        from blobforge.config import get_max_retries
        # Default should be 3
        self.assertEqual(get_max_retries(), 3)


class TestWorkerIdGeneration(unittest.TestCase):
    """Test persistent worker ID generation."""
    
    def test_worker_id_is_consistent(self):
        """Worker ID should be consistent across imports."""
        from blobforge.config import WORKER_ID, _generate_worker_id
        
        # Generate multiple times
        id1 = _generate_worker_id()
        id2 = _generate_worker_id()
        
        # Should be the same (deterministic based on machine)
        self.assertEqual(id1, id2)
        
        # Should be 12 characters (hex)
        self.assertEqual(len(id1), 12)
    
    def test_worker_id_is_hex(self):
        """Worker ID should be valid hex string."""
        from blobforge.config import _generate_worker_id
        
        worker_id = _generate_worker_id()
        # Should not raise
        int(worker_id, 16)


class TestIngestorTagGeneration(unittest.TestCase):
    """Test tag generation from file paths."""
    
    def test_get_tags_simple_path(self):
        """Should extract tags from simple path."""
        from blobforge.ingestor import get_tags
        
        tags = get_tags("books/fantasy/dragon.pdf")
        self.assertEqual(tags, ["books", "fantasy", "dragon"])
    
    def test_get_tags_nested_path(self):
        """Should handle deeply nested paths."""
        from blobforge.ingestor import get_tags
        
        tags = get_tags("a/b/c/d/file.pdf")
        self.assertEqual(tags, ["a", "b", "c", "d", "file"])
    
    def test_get_tags_removes_extension(self):
        """Should remove .pdf extension from filename."""
        from blobforge.ingestor import get_tags
        
        tags = get_tags("test.pdf")
        self.assertEqual(tags, ["test"])


class TestLfsPointerParsing(unittest.TestCase):
    """Test Git LFS pointer file parsing."""
    
    def test_parse_lfs_pointer(self):
        """Should extract SHA256 from LFS pointer."""
        from blobforge.ingestor import get_lfs_hash
        
        with tempfile.NamedTemporaryFile(mode='w', suffix='.pdf', delete=False) as f:
            f.write("version https://git-lfs.github.com/spec/v1\n")
            f.write("oid sha256:abc123def456abc123def456abc123def456abc123def456abc123def456abcd\n")
            f.write("size 12345\n")
            f.flush()
            
            result = get_lfs_hash(f.name)
            os.unlink(f.name)
        
        self.assertEqual(result, "abc123def456abc123def456abc123def456abc123def456abc123def456abcd")
    
    def test_parse_non_lfs_file(self):
        """Should return None for non-LFS files."""
        from blobforge.ingestor import get_lfs_hash
        
        with tempfile.NamedTemporaryFile(mode='wb', suffix='.pdf', delete=False) as f:
            f.write(b"%PDF-1.4 regular pdf content")
            f.flush()
            
            result = get_lfs_hash(f.name)
            os.unlink(f.name)
        
        self.assertIsNone(result)


class TestSha256Computation(unittest.TestCase):
    """Test SHA256 hash computation."""
    
    def test_compute_sha256(self):
        """Should compute correct SHA256 hash."""
        from blobforge.ingestor import compute_sha256
        
        with tempfile.NamedTemporaryFile(mode='wb', delete=False) as f:
            f.write(b"test content")
            f.flush()
            
            result = compute_sha256(f.name)
            os.unlink(f.name)
        
        # Known hash for "test content"
        expected = "6ae8a75555209fd6c44157c0aed8016e763ff435a19cf186f76863140143ff72"
        self.assertEqual(result, expected)


class TestCoordinatorWorkerCommands(unittest.TestCase):
    def test_workers_command_reads_coordinator_without_s3(self):
        coordinator = MagicMock()
        coordinator.snapshot.return_value = {
            "workers": [{
                "worker_id": "gpu-1", "hostname": "atlas", "status": "idle",
                "last_heartbeat": 1_700_000_000_000, "metadata": {}, "metrics": {},
            }]
        }
        args = Mock(active=False, verbose=False, coordinator_url=None, token=None)

        with patch("blobforge.cli._coordinator_client", return_value=coordinator):
            result = cli_module.cmd_workers(args)

        self.assertEqual(result, 0)
        coordinator.snapshot.assert_called_once_with()


if __name__ == '__main__':
    unittest.main()
