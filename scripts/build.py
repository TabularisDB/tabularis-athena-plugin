"""Build a Tabularis script archive with locked dependencies."""
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import tempfile
import zipfile

from jsonschema import validate

from smoke_package import smoke

ROOT = Path(__file__).resolve().parents[1]


def bundle_dependencies(stage, requirements):
    uv = shutil.which('uv')
    subprocess.run(
        [uv, 'export', '--quiet', '--locked', '--no-dev', '--no-emit-project',
         '--no-header', '--output-file', str(requirements)],
        cwd=ROOT, check=True,
    )
    if any(';' in line for line in requirements.read_text(encoding='utf-8').splitlines()
           if not line.lstrip().startswith('#')):
        raise SystemExit('The shared vendor directory requires unconditional runtime dependencies.')
    vendor = stage / '_vendor'
    subprocess.run(
        [uv, 'pip', 'install', '--python', sys.executable, '--target', str(vendor),
         '--link-mode', 'copy', '--only-binary', ':all:', '--require-hashes', '-r', str(requirements)],
        cwd=ROOT, check=True,
    )
    wheel_metadata = sorted(vendor.glob('*.dist-info/WHEEL'))
    if not wheel_metadata:
        raise SystemExit('No bundled wheels were installed.')
    for metadata in wheel_metadata:
        headers = metadata.read_text(encoding='utf-8').splitlines()
        tags = [line for line in headers if line.startswith('Tag: ')]
        if 'Root-Is-Purelib: true' not in headers or not tags or not all(
            tag.endswith('-none-any') for tag in tags
        ):
            raise SystemExit(f'The shared vendor directory requires pure Python wheels: {metadata.parent.name}')


def build():
    interpreters = {
        f'3.{minor}': subprocess.check_output(
            ['uv', 'python', 'find', '--no-project', '--no-python-downloads', f'3.{minor}'],
            cwd=ROOT, text=True,
        ).strip()
        for minor in range(11, 16)
    }
    manifest_path = ROOT / '.tabularium'
    manifest = json.loads(manifest_path.read_text(encoding='utf-8'))
    schema = ROOT / 'docs/reference/registry-driver.schema.json'
    validate(manifest, json.loads(schema.read_text(encoding='utf-8')))
    release_tag = os.getenv('GITHUB_REF_NAME') if os.getenv('GITHUB_REF_TYPE') == 'tag' else None
    if release_tag and release_tag != f'v{manifest["version"]}':
        raise SystemExit('Release tag must be v followed by the .tabularium version')

    subprocess.run([sys.executable, '-m', 'pytest', '-q'], cwd=ROOT, check=True)
    npm = shutil.which('npm')
    for task in ('typecheck', 'test', 'build'):
        subprocess.run([npm, 'run', task], cwd=ROOT / 'ui', check=True)

    system = {'Darwin': 'darwin', 'Linux': 'linux', 'Windows': 'win'}[platform.system()]
    arch = 'arm64' if platform.machine().lower() in ('arm64', 'aarch64') else 'x64'
    filename = f'amazon-athena-{manifest["version"]}-{system}-{arch}.zip'
    output = ROOT / 'dist'
    output.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=output) as temp:
        stage = Path(temp) / 'plugin'
        stage.mkdir()
        bundle_dependencies(stage, Path(temp) / 'requirements.txt')
        for name in ('.tabularium', 'plugin.py', 'README.md', 'LICENSE', 'uv.lock'):
            shutil.copy2(ROOT / name, stage / name)
        for directory in ('athena_plugin', 'assets', 'ui/dist', 'docs'):
            shutil.copytree(ROOT / directory, stage / directory)

        archive = Path(temp) / filename
        with zipfile.ZipFile(archive, 'w', zipfile.ZIP_DEFLATED) as bundle:
            for file in sorted(stage.rglob('*')):
                relative = file.relative_to(stage)
                if '__pycache__' in relative.parts or file.suffix == '.pyc':
                    continue
                # Runtime imports do not need package installation locks or console wrappers.
                if relative.as_posix() == '_vendor/.lock':
                    continue
                if relative.parts[:2] in (('_vendor', 'bin'), ('_vendor', 'Scripts')):
                    continue
                if relative.parent.as_posix() == '_vendor/setuptools' and file.suffix == '.exe':
                    continue
                if file.is_file():
                    bundle.write(file, relative.as_posix())
        smoke(archive, standalone=manifest_path, release_tag=release_tag, interpreters=interpreters)
        checksum = hashlib.sha256(archive.read_bytes()).hexdigest()
        archive.replace(output / filename)
        (output / (filename + '.sha256')).write_text(f'{checksum}  {filename}\n', encoding='utf-8')
        shutil.copy2(manifest_path, output / 'default.tabularium')
    print(output / filename)


if __name__ == '__main__':
    build()
