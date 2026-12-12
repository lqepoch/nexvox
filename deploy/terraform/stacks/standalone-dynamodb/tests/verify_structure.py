"""Gate the deliberately narrow root configuration; not a general Terraform validator.

校验明确限定的根配置，不作为通用 Terraform 校验器。
"""

import copy
import json
from pathlib import Path
import unittest


ROOT = Path(__file__).resolve().parents[1]
FILES = {"deployment.tf.json", "variables.tf.json", "outputs.tf.json"}


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate Terraform JSON key: {key}")
        result[key] = value
    return result


def check_config(files, docs):
    if files != FILES:
        raise ValueError("unexpected Terraform source files in deployment root")
    deploy = docs["deployment.tf.json"]
    if set(deploy) != {"terraform", "provider", "module"}:
        raise ValueError("unexpected top-level deployment configuration")
    if deploy["terraform"] != {
        "required_version": ">= 1.10.0, < 2.0.0",
        "required_providers": {"aws": {"source": "hashicorp/aws", "version": "6.75.0"}},
    }:
        raise ValueError("pinned AWS provider or backend boundary changed")
    if deploy["provider"] != {
        "aws": {
            "alias": "deployment",
            "region": "${var.target.region}",
            "allowed_account_ids": ["${var.target.account}"],
        }
    }:
        raise ValueError("expected exactly one provider with the approved region and account")
    if deploy["module"] != {
        "identity_store": {
            "source": "../../modules/identity-store",
            "providers": {"aws.identity_store": "aws.deployment"},
            "target": "${var.target}",
            "limits": "${var.identity_limits}",
        },
        "message_store": {
            "source": "../../modules/message-store",
            "providers": {"aws.message_store": "aws.deployment"},
            "region": "${var.target.region}",
            "table_name": "${var.target.message_table}",
            "writer_tenant_id": "${var.writer_tenant_id}",
            "max_read_request_units": "${var.message_limits.max_read_request_units}",
            "max_write_request_units": "${var.message_limits.max_write_request_units}",
        },
    }:
        raise ValueError("expected both existing child modules on the same guarded alias")
    if set(docs["variables.tf.json"]) != {"variable"}:
        raise ValueError("unexpected Terraform declarations in variables file")
    variables = docs["variables.tf.json"]["variable"]
    if set(variables) != {"target", "writer_tenant_id", "message_limits", "identity_limits"}:
        raise ValueError("unexpected deployment parameters")
    if any("default" in variable or variable.get("nullable") is not False
           for variable in variables.values()):
        raise ValueError("deployment inputs must be explicit and non-null")
    output = docs["outputs.tf.json"]
    if set(output) != {"locals", "output"} or set(output["output"]) != {"tables"}:
        raise ValueError("only the three table observations are an output")


class VerifyStructure(unittest.TestCase):
    def setUp(self):
        self.files = {p.name for p in ROOT.iterdir() if p.name.endswith((".tf", ".tf.json"))}
        self.docs = {name: json.loads((ROOT / name).read_text(), object_pairs_hook=unique_object)
                     for name in FILES}
        self.deploy = self.docs["deployment.tf.json"]

    def test_checked_in_root(self):
        check_config(self.files, self.docs)

    def test_account_guard_cannot_be_omitted_or_substituted(self):
        for value in (None, [], ["123456789012"], ["${var.target.region}"]):
            with self.subTest(value=value):
                docs = copy.deepcopy(self.docs)
                guard = docs["deployment.tf.json"]["provider"]["aws"]
                if value is None:
                    del guard["allowed_account_ids"]
                else:
                    guard["allowed_account_ids"] = value
                with self.assertRaises(ValueError):
                    check_config(self.files, docs)

    def test_no_unreviewed_provider_or_client_bypass(self):
        for key, value in (("skip_requesting_account_id", True), ("profile", "alternate"),
                           ("endpoints", {"dynamodb": "https://invalid.example.invalid"})):
            with self.subTest(key=key):
                docs = copy.deepcopy(self.docs)
                docs["deployment.tf.json"]["provider"]["aws"][key] = value
                with self.assertRaises(ValueError):
                    check_config(self.files, docs)

    def test_children_cannot_use_another_provider(self):
        for child, alias in (("identity_store", "aws.identity_store"),
                             ("message_store", "aws.message_store")):
            with self.subTest(child=child):
                docs = copy.deepcopy(self.docs)
                docs["deployment.tf.json"]["module"][child]["providers"][alias] = "aws"
                with self.assertRaises(ValueError):
                    check_config(self.files, docs)

    def test_no_root_resource_backend_or_hidden_configuration(self):
        for key in ("resource", "data"):
            with self.subTest(key=key):
                docs = copy.deepcopy(self.docs)
                docs["deployment.tf.json"][key] = {}
                with self.assertRaises(ValueError):
                    check_config(self.files, docs)
        self.deploy["terraform"]["backend"] = {"s3": {}}
        with self.assertRaises(ValueError):
            check_config(self.files, self.docs)
        with self.assertRaises(ValueError):
            check_config(self.files | {"override.tf"}, self.docs)


if __name__ == "__main__":
    unittest.main()
