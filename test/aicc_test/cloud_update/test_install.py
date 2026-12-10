import importlib.util
from pathlib import Path
import unittest

path = Path(__file__).resolve().parents[1] / "install-mock-cloud-test.py"
spec = importlib.util.spec_from_file_location("mock_cloud_install", path)
installer = importlib.util.module_from_spec(spec)
spec.loader.exec_module(installer)


class GatewayPatchTests(unittest.TestCase):
    def test_idempotent_route_preserves_existing_cloud_and_zone_blocks(self):
        original = 'if match $REQ.path "/aicc/*" then\n return "forward cloud";\nend\nexec zone;\n'
        document = {"servers": {"node_gateway": {"hook_point": {"main": {"blocks": {
            "default": {"priority": 1, "block": original}, "other": {"block": "keep;"}
        }}}}}}
        first = installer.gateway_patch(document, "metadata-cloud.test", 18082)
        text = first["servers"]["node_gateway"]["hook_point"]["main"]["blocks"]["default"]["block"]
        self.assertTrue(text.endswith(original))
        for path in ["/mock/*", "/v1/t2a_v2", "/v1/speech_to_text", "/v2/query/video_generation/*"]:
            self.assertIn(f'if match $REQ.path "{path}"', text)
        self.assertIn('if eq $REQ.host "metadata-cloud.test" then', text)
        second = installer.gateway_patch(first, "metadata-cloud.test", 18082)
        self.assertEqual(text, second["servers"]["node_gateway"]["hook_point"]["main"]["blocks"]["default"]["block"])
        self.assertEqual(second["servers"]["node_gateway"]["hook_point"]["main"]["blocks"]["other"]["block"], "keep;")


if __name__ == "__main__":
    unittest.main()
