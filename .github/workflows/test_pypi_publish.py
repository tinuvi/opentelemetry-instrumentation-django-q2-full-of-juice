import json
import shlex
import subprocess
import urllib.error
import urllib.request
from pathlib import Path


def execute_command(command: list[str] | str, path=None) -> str:
    if not path:
        path = Path("./").resolve()

    print(f"{execute_command.__name__}: current path: {path}")

    subprocess_params = {"capture_output": True, "encoding": "utf8", "cwd": str(path)}
    if type(command) is not str:
        return subprocess.run(command, **subprocess_params).stdout
    else:
        process_list = list()
        previous_process = None
        for command_part in command.split("|"):
            args = shlex.split(command_part)
            if previous_process is None:
                process = subprocess.Popen(
                    args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, cwd=str(path)
                )
            else:
                process = subprocess.Popen(
                    args,
                    stdin=previous_process.stdout,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    cwd=str(path),
                )
            process_list.append(process)
            previous_process = process
        last_process = process_list[-1]
        output, errors = last_process.communicate()
        result = output.decode("utf-8", "ignore")
        if errors:
            result += errors.decode("utf-8", "ignore")
        return result


def next_version_on_test_pypi(package_name):
    """The alpha after the highest one published, so that the cost doesn't grow with each publication."""
    prefix = "0.0.1a"
    url = f"https://test.pypi.org/pypi/{package_name}/json"
    try:
        with urllib.request.urlopen(url) as response:
            releases = json.loads(response.read().decode()).get("releases", {})
    except urllib.error.HTTPError as error:
        if error.code != 404:
            raise
        releases = {}
    published = [int(version.removeprefix(prefix)) for version in releases if version.startswith(prefix)]
    return f"{prefix}{max(published, default=-1) + 1}"


def publish_test_pypi(path=None):
    first_command = "yes"
    second_command = "poetry publish --build --repository testpypi"
    command_to_publish = "|".join([first_command, second_command])

    package_name = execute_command(["poetry", "version"], path=path).strip().rsplit(" ", 1)[0]
    version = next_version_on_test_pypi(package_name)
    print(execute_command(["poetry", "version", version], path=path).strip())
    result = execute_command(command_to_publish, path=path)
    print(f"Received result from pypi: {result}")
