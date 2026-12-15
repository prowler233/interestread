"""本机启动路径不应依赖全局安装或自动获得个人授权。"""
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import MagicMock, Mock, patch

from src.local_worker import find_cli
from src.start import start_local_worker


class LocalStartTests(TestCase):
    def test_noninteractive_nvm_discovery_and_absent_cli(self):
        with TemporaryDirectory() as root, patch("pathlib.Path.home", return_value=Path(root)), \
                patch.dict(os.environ, {"PATH": root}):
            launch = MagicMock()
            start_local_worker(launch, "http://127.0.0.1:8000")
            launch.assert_called_once()
            self.assertEqual(launch.call_args.args[1:], ("src.local_worker", "http://127.0.0.1:8000", "--token-stdin"))
            cli = Path(root) / ".nvm/versions/node/v24/bin/opencli"
            cli.parent.mkdir(parents=True)
            cli.touch(mode=0o700)
            self.assertEqual(find_cli(), str(cli))

    def test_default_launch_does_not_grant_access_without_token(self):
        from unittest.mock import MagicMock
        with patch("src.local_worker.find_cli", return_value="/bin/opencli"), \
                patch("sys.stdin.isatty", return_value=False), patch("getpass.getpass") as ask:
            launch = MagicMock()
            start_local_worker(launch, "http://127.0.0.1:8000")
            launch.assert_called_once()
            ask.assert_not_called()
            launch.return_value.stdin.__enter__.return_value.write.assert_not_called()
