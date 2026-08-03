from __future__ import annotations

import os
import unittest
from unittest.mock import AsyncMock, patch

from slurmbridge.registry import REMOTE_CLASSES, RemoteObjectSpec, remote
from slurmbridge.proxy import RemoteObject
from slurmbridge.runtime import Runtime


@remote
class Base:
    def __init__(self, value=0, *, option=False):
        self.value = value
        self.option = option

    def inherited(self):
        return "base"


@remote
class Child(Base):
    def child(self):
        return "child"


class RemoteDecoratorTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.previous = os.environ.pop("SLURMBRIDGE_REMOTE", None)

    def tearDown(self):
        if self.previous is not None:
            os.environ["SLURMBRIDGE_REMOTE"] = self.previous
        else:
            os.environ.pop("SLURMBRIDGE_REMOTE", None)

    async def test_local_construction_returns_bindable_spec(self):
        spec = Child(1, option=True)
        self.assertIsInstance(spec, RemoteObjectSpec)
        runtime = Runtime(
            "http://127.0.0.1:8000",
            "token",
            runtime_id="123",
        )
        create = AsyncMock(
            side_effect=lambda object_id, *_: {"object_id": object_id}
        )
        with patch.object(runtime, "create", new=create):
            bound = await spec.to(runtime)
        create.assert_awaited_once()
        self.assertIsInstance(bound, RemoteObject)
        self.assertIs(bound._runtime, runtime)
        self.assertEqual(bound._class_path, f"{__name__}:Child")
        self.assertEqual(create.await_args.args[2], (1,))
        self.assertEqual(create.await_args.args[3], {"option": True})
        self.assertIs(bound._remote_class, Child)

    async def test_to_accepts_runtime_and_id(self):
        spec = Child()
        runtime = Runtime(
            "http://127.0.0.1:8000",
            "token",
            runtime_id="123",
        )
        create = AsyncMock(
            side_effect=lambda object_id, *_: {"object_id": object_id}
        )
        with patch.object(runtime, "create", new=create):
            bound = await spec.to(runtime, "child-1")

        self.assertEqual(bound.object_id, "@persistent:child-1")

    def test_invalid_constructor_arguments_are_rejected_locally(self):
        with self.assertRaises(TypeError):
            Child(1, 2)

    def test_decorated_inheritance_is_registered(self):
        self.assertTrue(issubclass(Child, Base))
        self.assertIs(REMOTE_CLASSES[f"{__name__}:Base"], Base)
        self.assertIs(REMOTE_CLASSES[f"{__name__}:Child"], Child)

    def test_remote_construction_creates_real_child(self):
        os.environ["SLURMBRIDGE_REMOTE"] = "1"
        child = Child()
        self.assertIsInstance(child, Child)
        self.assertIsInstance(child, Base)
        self.assertEqual(child.inherited(), "base")

    def test_undecorated_child_cannot_inherit_remote_construction(self):
        class UndecoratedChild(Base):
            pass

        with self.assertRaisesRegex(TypeError, "not decorated"):
            UndecoratedChild()
