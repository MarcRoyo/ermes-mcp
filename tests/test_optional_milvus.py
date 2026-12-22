import unittest
from unittest.mock import patch

import MCPCustomServer as server


class OptionalMilvusTests(unittest.IsolatedAsyncioTestCase):
    async def test_unavailable_before_client_or_encoder(self):
        with (patch.object(server, "urlopen", side_effect=OSError),
              patch.object(server, "MilvusClient") as client,
              patch.object(server, "get_embedding_function") as encoder,
              patch.object(server, "base64_decode", return_value="example"),
              patch.object(server, "build_subject_response") as response,
              patch.object(server, "_milvus_client", None)):
            with self.assertRaisesRegex(server.MilvusException, "task semantic:up"):
                server.get_milvus_client()
            await server.classify_question("example", None, None)
            self.assertEqual(response.call_args.kwargs["reason"], "milvus_unavailable")
            client.assert_not_called()
            encoder.assert_not_called()
