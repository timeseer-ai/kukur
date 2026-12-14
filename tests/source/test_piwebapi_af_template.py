# SPDX-FileCopyrightText: 2025 Timeseer.AI
# SPDX-License-Identifier: Apache-2.0

import copy
import logging
import re
from unittest.mock import patch
from urllib.parse import parse_qs, urlparse

import pytest
import requests

from kukur import DataType
from kukur.base import SeriesSearch
from kukur.exceptions import InvalidSourceException, KukurException
from kukur.metadata import fields
from kukur.source.piwebapi_af.pi_asset_framework import (
    BatchRequestFailedException,
    ElementInOtherDatabaseException,
)
from kukur.source.piwebapi_af_template import from_config

WEB_API_URI = "https://pi.example.org/piwebapi/"
DATABASE_URI = f"{WEB_API_URI}assetdatabases/F1RDMyvy4jYfVEyvgGiLVLmYvAjR9OmSafhkGfF09iWIcaIwVk0tVFMtUElcVElNRVNFRVI"
ROOT_ID = "F1EmMyvy4jYfVEyvgGiLVLmYvAe-IYOLTf7xGIoGBFvZT1mwVk0tVFMtUElcVElNRVNFRVJcUkVBQ1RPUlM"
ROOT_URI = f"{WEB_API_URI}elements/{ROOT_ID}"
PHASES_ID = "F1MSRMyvy4jYfVEyvgGiLVLmYvA69wQlmWrDESLkkfNAL9XiAVk0tVFMtUElcVElNRVNFRVJcRU5VTUVSQVRJT05TRVRTW1BIQVNFU10"
PHASES_URI = f"{WEB_API_URI}enumerationsets/{PHASES_ID}/enumerationvalues"

BATCH_RESPONSE = {
    "GetAttributes": {
        "Status": 207,
        "Headers": {},
        "Content": {
            "Total": 2,
            "Items": [
                {
                    "Status": 200,
                    "Headers": {"Content-Type": "application/json; charset=utf-8"},
                    "Content": {
                        "Items": [
                            {
                                "WebId": "A1_1",
                                "Name": "Active",
                                "Description": "",
                                "Path": "\\\\vm-ts-pi\\Timeseer\\TSAI Houston\\Reactor01|Status|Active",
                                "Type": "Double",
                                "DefaultUnitsNameAbbreviation": "",
                                "DataReferencePlugIn": "PI Point",
                                "CategoryNames": ["Status"],
                                "Step": True,
                                "Span": 1.0,
                                "Zero": 0.0,
                            },
                            {
                                "WebId": "A1_2",
                                "Name": "Concentration",
                                "Description": "",
                                "Path": "\\\\vm-ts-pi\\Timeseer\\TSAI Houston\\Reactor01|Concentration",
                                "Type": "Double",
                                "DefaultUnitsNameAbbreviation": "",
                                "DataReferencePlugIn": "PI Point",
                                "CategoryNames": ["Measurement"],
                                "Step": False,
                                "Span": 200.0,
                                "Zero": 0.0,
                            },
                            {
                                "WebId": "A1_3",
                                "Name": "Level",
                                "Description": "",
                                "Path": "\\\\vm-ts-pi\\Timeseer\\TSAI Houston\\Reactor01|Level",
                                "Type": "Double",
                                "DefaultUnitsNameAbbreviation": "",
                                "DataReferencePlugIn": "PI Point",
                                "CategoryNames": ["Measurement"],
                                "Step": False,
                                "Span": 100.0,
                                "Zero": 0.0,
                            },
                            {
                                "WebId": "A1_4",
                                "Name": "Phase",
                                "Description": "",
                                "Path": "\\\\vm-ts-pi\\Timeseer\\TSAI Houston\\Reactor01|Status|Phase",
                                "Type": "EnumerationValue",
                                "TypeQualifier": "Phases",
                                "DefaultUnitsNameAbbreviation": "",
                                "DataReferencePlugIn": "PI Point",
                                "CategoryNames": ["Status"],
                                "Step": True,
                                "Span": 7.0,
                                "Zero": 0.0,
                                "Links": {"EnumerationValues": PHASES_URI},
                            },
                            {
                                "WebId": "A1_5",
                                "Name": "Status",
                                "Description": "",
                                "Path": "\\\\vm-ts-pi\\Timeseer\\TSAI Houston\\Reactor01|Status",
                                "Type": "Double",
                                "DefaultUnitsNameAbbreviation": "",
                                "DataReferencePlugIn": "",
                                "CategoryNames": [],
                                "Step": True,
                                "Span": None,
                                "Zero": None,
                            },
                            {
                                "WebId": "A1_6",
                                "Name": "Temperature",
                                "Description": "",
                                "Path": "\\\\vm-ts-pi\\Timeseer\\TSAI Houston\\Reactor01|Temperature",
                                "Type": "Double",
                                "DefaultUnitsNameAbbreviation": "",
                                "DataReferencePlugIn": "PI Point",
                                "CategoryNames": ["Measurement"],
                                "Step": False,
                                "Span": 100.0,
                                "Zero": 0.0,
                            },
                        ]
                    },
                },
                {
                    "Status": 200,
                    "Headers": {"Content-Type": "application/json; charset=utf-8"},
                    "Content": {
                        "Items": [
                            {
                                "WebId": "A2_1",
                                "Name": "Active",
                                "Description": "",
                                "Path": "\\\\vm-ts-pi\\Timeseer\\TSAI Antwerp\\Reactor02|Status|Active",
                                "Type": "Double",
                                "DefaultUnitsNameAbbreviation": "",
                                "DataReferencePlugIn": "PI Point",
                                "CategoryNames": ["Status"],
                                "Step": True,
                                "Span": 1.0,
                                "Zero": 0.0,
                            },
                            {
                                "WebId": "A2_2",
                                "Name": "Concentration",
                                "Description": "",
                                "Path": "\\\\vm-ts-pi\\Timeseer\\TSAI Antwerp\\Reactor02|Concentration",
                                "Type": "Double",
                                "DefaultUnitsNameAbbreviation": "",
                                "DataReferencePlugIn": "PI Point",
                                "CategoryNames": ["Measurement"],
                                "Step": False,
                                "Span": 200.0,
                                "Zero": 0.0,
                            },
                            {
                                "WebId": "A2_3",
                                "Name": "Level",
                                "Description": "",
                                "Path": "\\\\vm-ts-pi\\Timeseer\\TSAI Antwerp\\Reactor02|Level",
                                "Type": "Double",
                                "DefaultUnitsNameAbbreviation": "",
                                "DataReferencePlugIn": "PI Point",
                                "CategoryNames": ["Measurement"],
                                "Step": False,
                                "Span": 100.0,
                                "Zero": 0.0,
                            },
                            {
                                "WebId": "A2_4",
                                "Name": "Phase",
                                "Description": "",
                                "Path": "\\\\vm-ts-pi\\Timeseer\\TSAI Antwerp\\Reactor02|Status|Phase",
                                "Type": "Double",
                                "DefaultUnitsNameAbbreviation": "",
                                "DataReferencePlugIn": "PI Point",
                                "CategoryNames": ["Status"],
                                "Step": True,
                                "Span": 7.0,
                                "Zero": 0.0,
                            },
                            {
                                "WebId": "A2_5",
                                "Name": "Status",
                                "Description": "",
                                "Path": "\\\\vm-ts-pi\\Timeseer\\TSAI Antwerp\\Reactor02|Status",
                                "Type": "Double",
                                "DefaultUnitsNameAbbreviation": "",
                                "DataReferencePlugIn": "",
                                "CategoryNames": [],
                                "Step": True,
                                "Span": None,
                                "Zero": None,
                            },
                            {
                                "WebId": "A2_6",
                                "Name": "Temperature",
                                "Description": "",
                                "Path": "\\\\vm-ts-pi\\Timeseer\\TSAI Antwerp\\Reactor02|Temperature",
                                "Type": "Double",
                                "DefaultUnitsNameAbbreviation": "",
                                "DataReferencePlugIn": "PI Point",
                                "CategoryNames": ["Measurement"],
                                "Step": False,
                                "Span": 100.0,
                                "Zero": 0.0,
                            },
                        ]
                    },
                },
            ],
        },
    },
    "GetElements": {
        "Status": 200,
        "Headers": {"Content-Type": "application/json; charset=utf-8"},
        "Content": {
            "Items": [
                {
                    "WebId": "R1",
                    "Name": "Reactor01",
                    "Description": "Reactor Houston",
                    "CategoryNames": ["Production"],
                    "Links": {
                        "Attributes": "https://pi.example.org/piwebapi/elements/R1/attributes"
                    },
                },
                {
                    "WebId": "R2",
                    "Name": "Reactor02",
                    "Description": "Reactor Antwerp",
                    "CategoryNames": ["Test"],
                    "Links": {
                        "Attributes": "https://pi.example.org/piwebapi/elements/R2/attributes"
                    },
                },
            ]
        },
    },
}

BATCH_FILTER_ROOT_RESPONSE = {
    "GetAttributes": {
        "Status": 207,
        "Headers": {},
        "Content": {
            "Total": 1,
            "Items": [
                {
                    "Status": 200,
                    "Headers": {"Content-Type": "application/json; charset=utf-8"},
                    "Content": {
                        "Items": [
                            {
                                "WebId": "A2_1",
                                "Name": "Active",
                                "Description": "",
                                "Path": "\\\\vm-ts-pi\\Timeseer\\TSAI Antwerp\\Reactor02|Status|Active",
                                "Type": "Double",
                                "DefaultUnitsNameAbbreviation": "",
                                "DataReferencePlugIn": "PI Point",
                                "CategoryNames": ["Status"],
                                "Step": True,
                                "Span": 1.0,
                                "Zero": 0.0,
                            },
                            {
                                "WebId": "A2_2",
                                "Name": "Concentration",
                                "Description": "",
                                "Path": "\\\\vm-ts-pi\\Timeseer\\TSAI Antwerp\\Reactor02|Concentration",
                                "Type": "Double",
                                "DefaultUnitsNameAbbreviation": "",
                                "DataReferencePlugIn": "PI Point",
                                "CategoryNames": ["Measurement"],
                                "Step": False,
                                "Span": 200.0,
                                "Zero": 0.0,
                            },
                            {
                                "WebId": "A2_3",
                                "Name": "Level",
                                "Description": "",
                                "Path": "\\\\vm-ts-pi\\Timeseer\\TSAI Antwerp\\Reactor02|Level",
                                "Type": "Double",
                                "DefaultUnitsNameAbbreviation": "",
                                "DataReferencePlugIn": "PI Point",
                                "CategoryNames": ["Measurement"],
                                "Step": False,
                                "Span": 100.0,
                                "Zero": 0.0,
                            },
                            {
                                "WebId": "A2_4",
                                "Name": "Phase",
                                "Description": "",
                                "Path": "\\\\vm-ts-pi\\Timeseer\\TSAI Antwerp\\Reactor02|Status|Phase",
                                "Type": "Double",
                                "DefaultUnitsNameAbbreviation": "",
                                "DataReferencePlugIn": "PI Point",
                                "CategoryNames": ["Status"],
                                "Step": True,
                                "Span": 7.0,
                                "Zero": 0.0,
                            },
                            {
                                "WebId": "A2_5",
                                "Name": "Status",
                                "Description": "",
                                "Path": "\\\\vm-ts-pi\\Timeseer\\TSAI Antwerp\\Reactor02|Status",
                                "Type": "Double",
                                "DefaultUnitsNameAbbreviation": "",
                                "DataReferencePlugIn": "",
                                "CategoryNames": [],
                                "Step": True,
                                "Span": None,
                                "Zero": None,
                            },
                            {
                                "WebId": "A2_6",
                                "Name": "Temperature",
                                "Description": "",
                                "Path": "\\\\vm-ts-pi\\Timeseer\\TSAI Antwerp\\Reactor02|Temperature",
                                "Type": "Double",
                                "DefaultUnitsNameAbbreviation": "",
                                "DataReferencePlugIn": "PI Point",
                                "CategoryNames": ["Measurement"],
                                "Step": False,
                                "Span": 100.0,
                                "Zero": 0.0,
                            },
                        ]
                    },
                },
            ],
        },
    },
    "GetElements": {
        "Status": 200,
        "Headers": {"Content-Type": "application/json; charset=utf-8"},
        "Content": {
            "Items": [
                {
                    "WebId": "R2",
                    "Name": "Reactor02",
                    "Description": "Reactor Antwerp",
                    "CategoryNames": ["Test"],
                    "Links": {
                        "Attributes": "https://pi.example.org/piwebapi/elements/R2/attributes"
                    },
                },
            ]
        },
    },
}

BATCH_EMPTY_ATTRIBUTES_RESPONSE = {
    "GetAttributes": {
        "Status": 207,
        "Headers": {},
        "Content": {
            "Total": 1,
            "Items": [
                {
                    "Status": 200,
                    "Headers": {"Content-Type": "application/json; charset=utf-8"},
                    "Content": {},
                },
            ],
        },
    },
    "GetElements": {
        "Status": 200,
        "Headers": {"Content-Type": "application/json; charset=utf-8"},
        "Content": {
            "Items": [
                {
                    "WebId": "R1",
                    "Name": "Reactor01",
                    "Description": "Reactor Houston",
                    "CategoryNames": ["Production"],
                    "Links": {
                        "Attributes": "https://pi.example.org/piwebapi/elements/R1/attributes"
                    },
                },
            ]
        },
    },
}


BATCH_ERROR = {
    "GetAttributes": {
        "Status": 409,
        "Headers": {},
        "Content": "The following ParentIds did not complete successfully: GetElements.",
    },
    "GetElements": {
        "Status": 400,
        "Headers": {"Content-Type": "application/json; charset=utf-8"},
        "Content": {
            "Errors": [
                "The specified element category was not found in the specified Asset Database."
            ]
        },
    },
}


BATCH_GLOBAL_ERROR_ATTRIBUTES = {
    "GetAttributes": {
        "Status": 409,
        "Headers": {},
        "Content": "Error during GetAttributes requests.",
    },
    "GetElements": {
        "Status": 200,
        "Headers": {"Content-Type": "application/json; charset=utf-8"},
        "Content": {
            "Items": [
                {
                    "WebId": "R1",
                    "Name": "Reactor01",
                    "Description": "Reactor Houston",
                    "CategoryNames": ["Production"],
                    "Links": {
                        "Attributes": "https://pi.example.org/piwebapi/elements/R1/attributes"
                    },
                },
                {
                    "WebId": "R2",
                    "Name": "Reactor02",
                    "Description": "Reactor Antwerp",
                    "CategoryNames": ["Test"],
                    "Links": {
                        "Attributes": "https://pi.example.org/piwebapi/elements/R2/attributes"
                    },
                },
            ]
        },
    },
}

BATCH_PARTIAL_ERROR_ATTRIBUTES = {
    "GetAttributes": {
        "Status": 207,
        "Headers": {},
        "Content": {
            "Total": 2,
            "Items": [
                {
                    "Status": 404,
                    "Headers": {"Content-Type": "application/json; charset=utf-8"},
                    "Content": {
                        "Message": "No HTTP resource was found that matches the request URI 'https://pi.timeseer.ai/piwebapi/elements/F1EmMyvy4jYfVEyvgGiLVLmYvAwnVqd0a57xGIn2BFvZT1mwVk0tVFMtUElcVElNRVNFRVJcVFNBSSBBTlRXRVJQXFJFQUNUT1IwMg/attributestwid?searchFullHierarchy=true&selectedFields=Items.WebId%3BItems.Name%3BItems.Description%3BItems.Path%3BItems.CategoryNames%3BItems.DataReferencePlugin%3BItems.Type%3BItems.TypeQualifier%3BItems.DefaultUnitsNameAbbreviation%3BItems.Step%3BItems.Span%3BItems.Zero%3BItems.Links.EnumerationValues&maxCount=150000'."
                    },
                },
                {
                    "Status": 200,
                    "Headers": {"Content-Type": "application/json; charset=utf-8"},
                    "Content": {
                        "Items": [
                            {
                                "WebId": "A2_2",
                                "Name": "Concentration",
                                "Description": "",
                                "Path": "\\\\vm-ts-pi\\Timeseer\\TSAI Antwerp\\Reactor02|Concentration",
                                "Type": "Double",
                                "DefaultUnitsNameAbbreviation": "",
                                "DataReferencePlugIn": "PI Point",
                                "CategoryNames": ["Measurement"],
                                "Step": False,
                                "Span": 200.0,
                                "Zero": 0.0,
                            },
                        ],
                    },
                },
            ],
        },
    },
    "GetElements": {
        "Status": 200,
        "Headers": {"Content-Type": "application/json; charset=utf-8"},
        "Content": {
            "Items": [
                {
                    "WebId": "R1",
                    "Name": "Reactor01",
                    "Description": "Reactor Houston",
                    "CategoryNames": ["Production"],
                    "Links": {
                        "Attributes": "https://pi.example.org/piwebapi/elements/R1/attributes"
                    },
                },
                {
                    "WebId": "R2",
                    "Name": "Reactor02",
                    "Description": "Reactor Antwerp",
                    "CategoryNames": ["Test"],
                    "Links": {
                        "Attributes": "https://pi.example.org/piwebapi/elements/R2/attributes"
                    },
                },
            ]
        },
    },
}


PHASES_RESPONSE = {
    "Items": [
        {
            "Name": "Phase1",
            "Value": 0,
        },
        {
            "Name": "Phase2",
            "Value": 1,
        },
    ]
}

BATCH_ATTRIBUTE_CATEGORY_RESPONSE = {
    "GetElement": {
        "Status": 207,
        "Headers": {},
        "Content": {
            "Total": 2,
            "Items": [
                {
                    "Status": 200,
                    "Content": {
                        "WebId": "R1",
                        "Name": "Reactor01",
                        "Description": "",
                        "TemplateName": "Reactor",
                        "CategoryNames": [],
                    },
                },
                {
                    "Status": 200,
                    "Content": {
                        "WebId": "R2",
                        "Name": "Reactor02",
                        "Description": "",
                        "TemplateName": "Reactor",
                        "CategoryNames": [],
                    },
                },
            ],
        },
    },
    "GetAttributes": {
        "Status": 200,
        "Content": {
            "Items": [
                {
                    "WebId": "A1",
                    "Name": "Level",
                    "Description": "",
                    "Path": "\\\\vm-ts-pi\\WriteBack\\Reactors\\Reactor01|Level",
                    "Type": "Double",
                    "TypeQualifier": "",
                    "DefaultUnitsNameAbbreviation": "",
                    "DataReferencePlugIn": "PI Point",
                    "CategoryNames": ["Validation"],
                    "Step": False,
                    "Span": 100.0,
                    "Zero": 0.0,
                    "Links": {"Element": "https://pi.timeseer.ai/piwebapi/elements/A1"},
                },
                {
                    "WebId": "A2",
                    "Name": "Active",
                    "Description": "",
                    "Path": "\\\\vm-ts-pi\\WriteBack\\Reactors\\Reactor02|Status|Active",
                    "Type": "Double",
                    "TypeQualifier": "",
                    "DefaultUnitsNameAbbreviation": "",
                    "DataReferencePlugIn": "PI Point",
                    "CategoryNames": ["Validation"],
                    "Step": False,
                    "Span": 100.0,
                    "Zero": 0.0,
                    "Links": {"Element": "https://pi.timeseer.ai/piwebapi/elements/A2"},
                },
            ]
        },
    },
}


class MockResponse:
    def __init__(self, json_data, status_code):
        self.json_data = json_data
        self.status_code = status_code

    def raise_for_status(self):
        return

    def json(self):
        return self.json_data


def mocked_requests_post(*args, **kwargs):
    if args[0] == f"{WEB_API_URI}batch":
        if "GetElement" in kwargs["json"]:
            uri = kwargs["json"]["GetAttributes"]["Resource"]
            assert '"Validation Series"' in parse_qs(urlparse(uri).query)["query"][0]
            return MockResponse(BATCH_ATTRIBUTE_CATEGORY_RESPONSE, 200)

        if "categoryName=Invalid" in kwargs["json"]["GetElements"]["Resource"]:
            return MockResponse(BATCH_ERROR, 200)

        if "templateName=Reactor" in kwargs["json"]["GetElements"]["Resource"]:
            uri = kwargs["json"]["GetElements"]["Resource"]
            assert parse_qs(urlparse(uri).query)["webIdType"] == ["Full"]
            assert uri.startswith(f"{DATABASE_URI}/elements") or uri.startswith(
                f"{ROOT_URI}/elements"
            )
            if uri.startswith(f"{DATABASE_URI}/elements"):
                return MockResponse(BATCH_RESPONSE, 200)
            if uri.startswith(f"{ROOT_URI}/elements"):
                return MockResponse(BATCH_FILTER_ROOT_RESPONSE, 200)
    raise Exception(args[0])


def mocked_requests_category_paginated(*args, **kwargs):
    if args[0] == f"{WEB_API_URI}batch":
        match = re.search(
            "startIndex=(\\d+)", kwargs["json"]["GetAttributes"]["Resource"]
        )
        assert match is not None
        start_index = int(match.group(1))
        if start_index == 0:
            return MockResponse(
                {
                    "GetElement": {
                        "Status": 207,
                        "Headers": {},
                        "Content": {
                            "Total": 1,
                            "Items": [
                                {
                                    "Status": 200,
                                    "Content": {
                                        "WebId": "R1",
                                        "Name": "Reactor01",
                                        "Description": "",
                                        "TemplateName": "Reactor",
                                        "CategoryNames": [],
                                    },
                                },
                            ],
                        },
                    },
                    "GetAttributes": {
                        "Status": 200,
                        "Content": {
                            "Items": [
                                {
                                    "WebId": "A1",
                                    "Name": "Level",
                                    "Description": "",
                                    "Path": "\\\\vm-ts-pi\\WriteBack\\Reactors\\Reactor01|Level",
                                    "Type": "Double",
                                    "TypeQualifier": "",
                                    "DefaultUnitsNameAbbreviation": "",
                                    "DataReferencePlugIn": "PI Point",
                                    "CategoryNames": ["Validation"],
                                    "Step": False,
                                    "Span": 100.0,
                                    "Zero": 0.0,
                                    "Links": {
                                        "Element": "https://pi.timeseer.ai/piwebapi/elements/A1"
                                    },
                                },
                            ]
                        },
                    },
                },
                207,
            )
        if start_index == 1:
            return MockResponse(
                {
                    "GetElement": {
                        "Status": 207,
                        "Headers": {},
                        "Content": {
                            "Total": 1,
                            "Items": [
                                {
                                    "Status": 200,
                                    "Content": {
                                        "WebId": "R2",
                                        "Name": "Reactor02",
                                        "Description": "",
                                        "TemplateName": "Reactor",
                                        "CategoryNames": [],
                                    },
                                },
                            ],
                        },
                    },
                    "GetAttributes": {
                        "Status": 200,
                        "Content": {
                            "Items": [
                                {
                                    "WebId": "A2",
                                    "Name": "Active",
                                    "Description": "",
                                    "Path": "\\\\vm-ts-pi\\WriteBack\\Reactors\\Reactor02|Status|Active",
                                    "Type": "Double",
                                    "TypeQualifier": "",
                                    "DefaultUnitsNameAbbreviation": "",
                                    "DataReferencePlugIn": "PI Point",
                                    "CategoryNames": ["Validation"],
                                    "Step": False,
                                    "Span": 100.0,
                                    "Zero": 0.0,
                                    "Links": {
                                        "Element": "https://pi.timeseer.ai/piwebapi/elements/A2"
                                    },
                                },
                            ]
                        },
                    },
                },
                207,
            )
        if start_index == 2:
            return MockResponse(
                {
                    "GetElement": {
                        "Status": 400,
                        "Headers": {},
                        "Content": "Some JSON paths did not select any tokens: $.GetAttributes.Content.Items[*].Links.Element.",
                    },
                    "GetAttributes": {
                        "Status": 200,
                        "Headers": {"Content-Type": "application/json; charset=utf-8"},
                        "Content": {"Items": []},
                    },
                },
                207,
            )

    raise Exception(args[0])


def _template_page(element_web_id, element_name, attribute_web_id):
    return {
        "GetElements": {
            "Status": 200,
            "Headers": {"Content-Type": "application/json; charset=utf-8"},
            "Content": {
                "Items": [
                    {
                        "WebId": element_web_id,
                        "Name": element_name,
                        "Description": "",
                        "CategoryNames": [],
                        "Links": {
                            "Attributes": f"https://pi.example.org/piwebapi/elements/{element_web_id}/attributes"
                        },
                    },
                ]
            },
        },
        "GetAttributes": {
            "Status": 207,
            "Headers": {},
            "Content": {
                "Total": 1,
                "Items": [
                    {
                        "Status": 200,
                        "Headers": {"Content-Type": "application/json; charset=utf-8"},
                        "Content": {
                            "Items": [
                                {
                                    "WebId": attribute_web_id,
                                    "Name": "Level",
                                    "Description": "",
                                    "Path": f"\\\\vm-ts-pi\\Timeseer\\{element_name}|Level",
                                    "Type": "Double",
                                    "DefaultUnitsNameAbbreviation": "",
                                    "DataReferencePlugIn": "PI Point",
                                    "CategoryNames": ["Measurement"],
                                    "Step": False,
                                    "Span": 100.0,
                                    "Zero": 0.0,
                                },
                            ]
                        },
                    },
                ],
            },
        },
    }


def mocked_requests_template_paginated(*args, **kwargs):
    if args[0] == f"{WEB_API_URI}batch":
        match = re.search(
            "startIndex=(\\d+)", kwargs["json"]["GetElements"]["Resource"]
        )
        assert match is not None
        start_index = int(match.group(1))
        if start_index == 0:
            return MockResponse(_template_page("R1", "Reactor01", "A1"), 207)
        if start_index == 1:
            return MockResponse(_template_page("R2", "Reactor02", "A2"), 207)
        if start_index == 2:
            return MockResponse(
                {
                    "GetElements": {
                        "Status": 200,
                        "Headers": {},
                        "Content": {"Items": []},
                    },
                    "GetAttributes": {
                        "Status": 400,
                        "Headers": {},
                        "Content": "Some JSON paths did not select any tokens: $.GetElements.Content.Items[*].Links.Attributes.",
                    },
                },
                207,
            )

    raise Exception(args[0])


def mocked_requests_batch_global_error_attributes(*args, **kwargs):
    if args[0] == f"{WEB_API_URI}batch":
        return MockResponse(BATCH_GLOBAL_ERROR_ATTRIBUTES, 200)
    raise Exception(args[0])


def mocked_requests_batch_error_attributes(*args, **kwargs):
    if args[0] == f"{WEB_API_URI}batch":
        return MockResponse(BATCH_PARTIAL_ERROR_ATTRIBUTES, 200)
    raise Exception(args[0])


def mocked_requests_empty_attributes(*args, **kwargs):
    if args[0] == f"{WEB_API_URI}batch":
        if "GetElements" in kwargs["json"]:
            response = BATCH_EMPTY_ATTRIBUTES_RESPONSE
            return MockResponse(response, 200)

    raise Exception(args[0])


def mocked_requests_get(*args, **kwargs):
    if args[0] == f"{ROOT_URI}":
        return MockResponse({"Links": {"Database": DATABASE_URI}}, 200)

    if args[0] == PHASES_URI:
        return MockResponse(PHASES_RESPONSE, 200)

    raise Exception(args[0])


def mocked_requests_get_invalid_database(*args, **kwargs):
    if args[0] == f"{ROOT_URI}":
        return MockResponse(
            {"Links": {"Database": "https://pi.example.org/piwebapi/hacker"}}, 200
        )

    raise Exception(args[0])


@patch("requests.Session.post", side_effect=mocked_requests_post)
@patch("requests.Session.get", side_effect=mocked_requests_get)
def test_search(_post, _get) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "element_template": "Reactor",
        }
    )
    series_metadata = list(source.search(SeriesSearch("Test")))
    assert len(series_metadata) == 10

    concentration = [
        metadata
        for metadata in series_metadata
        if metadata.series.field == "Concentration"
    ]
    assert len(concentration) == 2

    templates = [metadata.get_field_by_name("Reactor") for metadata in concentration]
    assert "Reactor01" in templates
    assert "Reactor02" in templates

    metadata = [
        metadata
        for metadata in concentration
        if metadata.get_field_by_name("Reactor") == "Reactor01"
    ][0]

    assert metadata.series.tags["series name"] == "Reactor01"
    assert metadata.series.tags["__id__"] == "A1_2"
    assert metadata.get_field_by_name("description") == "Reactor Houston"
    assert metadata.get_field_by_name("data type") == DataType.FLOAT64
    assert metadata.get_field_by_name("Element category") == "Production"
    assert metadata.get_field_by_name("Attribute category") == "Measurement"


@patch("requests.Session.post", side_effect=mocked_requests_post)
@patch("requests.Session.get", side_effect=mocked_requests_get)
def test_search_attribute_as_tag(_post, _get) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "element_template": "Reactor",
            "attributes_as_fields": False,
        }
    )
    series_metadata = list(source.search(SeriesSearch("Test")))
    assert len(series_metadata) == 10

    concentration = [
        metadata
        for metadata in series_metadata
        if metadata.series.tags["series name"] == "Concentration"
    ]
    assert len(concentration) == 2

    metadata = [
        metadata
        for metadata in concentration
        if metadata.get_field_by_name("Reactor") == "Reactor01"
    ][0]

    assert metadata.series.tags["element"] == "Reactor01"
    assert metadata.series.tags["__id__"] == "A1_2"


@patch("requests.Session.post", side_effect=mocked_requests_post)
@patch("requests.Session.get", side_effect=mocked_requests_get)
def test_search_attribute_path(_post, _get) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "element_template": "Reactor",
            "attributes_as_fields": False,
            "use_attribute_path": True,
        }
    )
    series_metadata = list(source.search(SeriesSearch("Test")))
    assert len(series_metadata) == 10

    active = [
        metadata
        for metadata in series_metadata
        if metadata.series.tags["series name"] == "Status|Active"
    ]
    assert len(active) == 2


def test_search_missing_element_template() -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
        }
    )
    empty = list(source.search(SeriesSearch("Test")))
    assert len(empty) == 0


@patch("requests.Session.post", side_effect=mocked_requests_post)
def test_search_attribute_filter(_post) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "element_template": "Reactor",
            "attribute_names": ["Level", "Status|Active"],
        }
    )
    series_metadata = list(source.search(SeriesSearch("Test")))
    assert len(series_metadata) == 4

    active = [
        metadata for metadata in series_metadata if metadata.series.field == "Active"
    ]
    assert len(active) == 2


@patch("requests.Session.post", side_effect=mocked_requests_post)
def test_search_invalid_category(_post) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "element_template": "Reactor",
            "element_category": "Invalid",
        }
    )
    with pytest.raises(KukurException):
        list(source.search(SeriesSearch("Test")))


@patch("requests.Session.post", side_effect=mocked_requests_post)
@patch("requests.Session.get", side_effect=mocked_requests_get)
def test_search_root_uri(_post, _get) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "root_id": ROOT_ID,
            "element_template": "Reactor",
        }
    )
    series_metadata = list(source.search(SeriesSearch("Test")))
    assert len(series_metadata) == 5


@patch("requests.Session.post", side_effect=mocked_requests_post)
@patch("requests.Session.get", side_effect=mocked_requests_get_invalid_database)
def test_search_invalid_root_uri(_post, _get) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "root_id": ROOT_ID,
            "element_template": "Reactor",
        }
    )
    with pytest.raises(ElementInOtherDatabaseException):
        list(source.search(SeriesSearch("Test")))


@patch("requests.Session.post", side_effect=mocked_requests_empty_attributes)
def test_search_no_attributes(_) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "element_template": "Reactor",
        }
    )
    series = list(source.search(SeriesSearch("Test")))
    assert len(series) == 0


@patch("requests.Session.post", side_effect=mocked_requests_post)
@patch("requests.Session.get", side_effect=mocked_requests_get)
def test_search_dictionary(_post, _get) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "element_template": "Reactor",
        }
    )
    series_metadata = list(source.search(SeriesSearch("Test")))
    assert len(series_metadata) == 10

    phases = [
        metadata for metadata in series_metadata if metadata.series.field == "Phase"
    ]
    assert len(phases) == 2

    templates = [metadata.get_field_by_name("Reactor") for metadata in phases]
    assert "Reactor01" in templates
    assert "Reactor02" in templates

    metadata = [
        metadata
        for metadata in phases
        if metadata.get_field_by_name("Reactor") == "Reactor01"
    ][0]

    assert metadata.get_field_by_name("data type") == DataType.DICTIONARY
    assert metadata.get_field_by_name("dictionary").mapping == {
        0: "Phase1",
        1: "Phase2",
    }


@patch("requests.Session.post", side_effect=mocked_requests_post)
def test_search_by_category(_post) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "attribute_category": "Validation Series",
        }
    )
    all_series = list(source.search(SeriesSearch("Test")))
    assert len(all_series) == 2
    assert all_series[0].series.tags["series name"] == "Reactor01"


@patch("requests.Session.post", side_effect=mocked_requests_post)
def test_search_by_category_field_tag(_post) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "attribute_category": "Validation Series",
            "attributes_as_fields": False,
        }
    )
    all_series = list(source.search(SeriesSearch("Test")))
    assert len(all_series) == 2
    assert all_series[0].series.tags["series name"] == "Level"
    assert all_series[0].series.tags["element"] == "Reactor01"


@patch("requests.Session.post", side_effect=mocked_requests_post)
def test_search_by_category_use_path(_post) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "attribute_category": "Validation Series",
            "attributes_as_fields": False,
            "use_attribute_path": True,
        }
    )
    all_series = list(source.search(SeriesSearch("Test")))
    assert len(all_series) == 2
    assert all_series[1].series.tags["series name"] == "Status|Active"
    assert all_series[1].series.tags["element"] == "Reactor02"


@patch("requests.Session.post", side_effect=mocked_requests_category_paginated)
def test_search_by_category_pagination(_post) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "attribute_category": "Validation",
            "max_returned_metadata_items_per_call": 1,
        }
    )
    all_series = list(source.search(SeriesSearch("Test")))
    assert len(all_series) == 2
    assert all_series[0].series.tags["series name"] == "Reactor01"


@patch("requests.Session.post", side_effect=mocked_requests_template_paginated)
def test_search_template_pagination(_post) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "element_template": "Reactor",
            "max_returned_metadata_items_per_call": 1,
        }
    )
    all_series = list(source.search(SeriesSearch("Test")))
    assert len(all_series) == 2
    assert all_series[0].series.tags["series name"] == "Reactor01"
    assert all_series[1].series.tags["series name"] == "Reactor02"


@patch(
    "requests.Session.post", side_effect=mocked_requests_batch_global_error_attributes
)
def test_search_global_error_get_attributes(_) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "element_template": "Reactor",
        }
    )
    with pytest.raises(BatchRequestFailedException):
        list(source.search(SeriesSearch("Test")))


@patch("requests.Session.post", side_effect=mocked_requests_batch_error_attributes)
def test_search_error_get_attributes(_) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "element_template": "Reactor",
        }
    )
    with pytest.raises(BatchRequestFailedException):
        list(source.search(SeriesSearch("Test")))


ELEMENT_PATHS = {
    "R1": "\\\\vm-ts-pi\\Timeseer\\Reactor01",
    "R2": "\\\\vm-ts-pi\\Timeseer\\Reactor02",
}

METADATA_ATTRIBUTE_VALUES = {
    "R1": [
        ("Location", {"Value": "Houston", "Good": True}),
        ("Status|Active", {"Value": 1.0, "Good": True}),
        ("Other|Active", {"Value": 0.0, "Good": True}),
        (
            "Status|Phase",
            {"Value": {"Name": "Phase2", "Value": 1, "IsSystem": False}, "Good": True},
        ),
    ],
    "R2": [
        ("Location", {"Value": "Antwerp", "Good": False}),
        (
            "Status|Phase",
            {
                "Value": {"Name": "No Data", "Value": 248, "IsSystem": True},
                "Good": True,
            },
        ),
    ],
}

METADATA_ATTRIBUTES = {
    "location": "Location",
    "active": "Status|Active",
    "phase": "Status|Phase",
}


def _with_element_paths(response: dict) -> dict:
    response = copy.deepcopy(response)
    if "GetElements" in response:
        elements = response["GetElements"]["Content"]["Items"]
    else:
        elements = [
            item["Content"] for item in response["GetElement"]["Content"]["Items"]
        ]
    for element in elements:
        element["Path"] = ELEMENT_PATHS[element["WebId"]]
    return response


def _metadata_attribute_response(batch_query: dict) -> dict:
    result = {}
    for batch_id, request in batch_query.items():
        url = urlparse(request["Resource"])
        assert url.path.endswith("/value")
        web_id = url.path.split("/")[-2]
        query = parse_qs(url.query)
        name_filter = query["nameFilter"][0]
        search_full_hierarchy = query["searchFullHierarchy"][0] == "true"
        if web_id == "R2" and name_filter == "Active":
            result[batch_id] = {
                "Status": 400,
                "Headers": {},
                "Content": {"Errors": ["Lookup failed"]},
            }
            continue
        items = [
            {"Path": f"{ELEMENT_PATHS[web_id]}|{path}", "Value": value}
            for path, value in METADATA_ATTRIBUTE_VALUES[web_id]
            if path.split("|")[-1] == name_filter
            and (search_full_hierarchy or "|" not in path)
        ]
        result[batch_id] = {"Status": 200, "Headers": {}, "Content": {"Items": items}}
    return result


def mocked_requests_metadata_attributes(*args, **kwargs):
    if args[0] == f"{WEB_API_URI}batch":
        batch_query = kwargs["json"]
        if "GetElements" in batch_query:
            return MockResponse(_with_element_paths(BATCH_RESPONSE), 200)
        if "GetElement" in batch_query:
            return MockResponse(
                _with_element_paths(BATCH_ATTRIBUTE_CATEGORY_RESPONSE), 200
            )
        assert kwargs["timeout"] == 10
        return MockResponse(_metadata_attribute_response(batch_query), 207)
    raise Exception(args[0])


def mocked_requests_metadata_attributes_timeout(*args, **kwargs):
    if args[0] == f"{WEB_API_URI}batch":
        batch_query = kwargs["json"]
        if "GetElements" in batch_query:
            return MockResponse(_with_element_paths(BATCH_RESPONSE), 200)
        raise requests.exceptions.ReadTimeout("Read timed out")
    raise Exception(args[0])


@patch("requests.Session.get", side_effect=mocked_requests_get)
@patch("requests.Session.post", side_effect=mocked_requests_metadata_attributes)
def test_search_metadata_attributes(post, _get, caplog) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "element_template": "Reactor",
            "metadata_attributes": METADATA_ATTRIBUTES,
        }
    )
    with caplog.at_level(logging.WARNING):
        series_metadata = list(source.search(SeriesSearch("Test")))
    assert len(series_metadata) == 10

    assert len(post.call_args_list) == 2
    assert len(post.call_args_list[1].kwargs["json"]) == 2 * len(METADATA_ATTRIBUTES)

    for metadata in series_metadata:
        if metadata.series.tags["series name"] == "Reactor01":
            assert metadata.get_field_by_name("location") == "Houston"
            assert metadata.get_field_by_name("active") == 1.0
            assert metadata.get_field_by_name("phase") == "Phase2"
        else:
            assert metadata.get_field_by_name("location") is None
            assert metadata.get_field_by_name("active") is None
            assert metadata.get_field_by_name("phase") is None

    assert "Lookup failed" in caplog.text


@patch("requests.Session.post", side_effect=mocked_requests_metadata_attributes)
def test_search_by_category_metadata_attributes(_post) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "attribute_category": "Validation Series",
            "metadata_attributes": METADATA_ATTRIBUTES,
        }
    )
    series_metadata = list(source.search(SeriesSearch("Test")))
    assert len(series_metadata) == 2
    assert series_metadata[0].series.tags["series name"] == "Reactor01"
    assert series_metadata[0].get_field_by_name("location") == "Houston"
    assert series_metadata[1].series.tags["series name"] == "Reactor02"
    assert series_metadata[1].get_field_by_name("location") is None


@patch("requests.Session.get", side_effect=mocked_requests_get)
@patch("requests.Session.post", side_effect=mocked_requests_metadata_attributes)
def test_search_metadata_attributes_known_field(_post, _get, caplog) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "element_template": "Reactor",
            "metadata_attributes": {
                "description": "Location",
                "functional lower limit": "Status|Phase",
                "functional upper limit": "Status|Active",
            },
        }
    )
    with caplog.at_level(logging.WARNING):
        series_metadata = list(source.search(SeriesSearch("Test")))
    metadata = [
        metadata
        for metadata in series_metadata
        if metadata.series.tags["series name"] == "Reactor01"
    ][0]
    assert metadata.get_field(fields.Description) == "Houston"
    assert metadata.get_field(fields.LimitLowFunctional) == 0.0
    assert metadata.get_field(fields.LimitHighFunctional) == 1.0
    assert caplog.text.count("Invalid value") == 1
    assert "element Reactor01" in caplog.text


@patch("requests.Session.get", side_effect=mocked_requests_get)
@patch("requests.Session.post", side_effect=mocked_requests_metadata_attributes_timeout)
def test_search_metadata_attributes_timeout(_post, _get, caplog) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "element_template": "Reactor",
            "metadata_attributes": METADATA_ATTRIBUTES,
        }
    )
    with caplog.at_level(logging.WARNING):
        series_metadata = list(source.search(SeriesSearch("Test")))
    assert len(series_metadata) == 10
    for metadata in series_metadata:
        assert metadata.get_field_by_name("location") is None
    assert "Read timed out" in caplog.text


ANCESTOR_DATABASE_PATH = "\\\\vm-ts-pi\\Timeseer"

# path relative to the database: (WebId, element template, attribute values)
ANCESTOR_ELEMENTS: dict[str, tuple[str, str, dict]] = {
    "TSAI": ("C1", "Company", {"Name": "TSAI Group"}),
    "TSAI\\Houston": ("P1", "Plant", {"Country": "USA"}),
    "TSAI\\Houston\\Line1": ("L1", "Line", {"Country": "Texas"}),
    "TSAI\\Houston\\Line1\\Reactor01": ("R1", "Reactor", {"Material": "Steel"}),
    "TSAI\\Antwerp": ("P2", "plant", {"Country": "Belgium"}),
    "TSAI\\Antwerp\\Reactor02": ("R2", "Reactor", {"Material": "Stainless steel"}),
    "TSAI\\Antwerp\\Reactor03": (
        "R3",
        "Reactor",
        {"Country": {"Value": "Nowhere", "Good": False}},
    ),
}


class _AncestorAssetFramework:
    """Answer batch requests for an AF database with a hierarchy of elements."""

    def __init__(
        self,
        failing_paths: list[str] | None = None,
        failing_values: list[str] | None = None,
    ):
        self.elements = {
            f"{ANCESTOR_DATABASE_PATH}\\{path}": element
            for path, element in ANCESTOR_ELEMENTS.items()
        }
        self.failing_paths = [
            f"{ANCESTOR_DATABASE_PATH}\\{path}" for path in failing_paths or []
        ]
        self.ancestor_requests: list[list[str]] = []
        self.failing_values = failing_values or []
        self.value_requests: list[list[str]] = []

    def post(self, *args, **kwargs):
        assert args[0] == f"{WEB_API_URI}batch"
        batch_query = kwargs["json"]
        if "GetElements" in batch_query:
            return MockResponse(self._search(batch_query), 207)
        resources = [urlparse(request["Resource"]) for request in batch_query.values()]
        if all(url.path == "/piwebapi/elements" for url in resources):
            return MockResponse(self._ancestors(batch_query), 207)
        return MockResponse(self._values(batch_query), 207)

    def _search(self, batch_query: dict) -> dict:
        query = parse_qs(urlparse(batch_query["GetElements"]["Resource"]).query)
        start_index = int(query["startIndex"][0])
        max_count = int(query["maxCount"][0])
        reactors = [
            (path, web_id)
            for path, (web_id, template_name, _) in self.elements.items()
            if template_name == "Reactor"
        ][start_index : start_index + max_count]
        return {
            "GetElements": {
                "Status": 200,
                "Headers": {},
                "Content": {
                    "Items": [
                        {
                            "WebId": web_id,
                            "Name": path.rsplit("\\", 1)[1],
                            "Path": path,
                            "Description": "",
                            "CategoryNames": [],
                        }
                        for path, web_id in reactors
                    ]
                },
            },
            "GetAttributes": {
                "Status": 207,
                "Headers": {},
                "Content": {
                    "Items": [
                        {
                            "Status": 200,
                            "Headers": {},
                            "Content": {
                                "Items": [
                                    {
                                        "WebId": f"{web_id}_1",
                                        "Name": "Level",
                                        "Description": "",
                                        "Path": f"{path}|Level",
                                        "Type": "Double",
                                        "DefaultUnitsNameAbbreviation": "",
                                        "DataReferencePlugIn": "PI Point",
                                        "CategoryNames": [],
                                        "Step": False,
                                        "Span": 100.0,
                                        "Zero": 0.0,
                                    }
                                ]
                            },
                        }
                        for path, web_id in reactors
                    ]
                },
            },
        }

    def _ancestors(self, batch_query: dict) -> dict:
        result = {}
        paths = []
        for batch_id, request in batch_query.items():
            query = parse_qs(urlparse(request["Resource"]).query)
            assert query["webIdType"] == ["Full"]
            path = query["path"][0]
            paths.append(path)
            if path not in self.elements or path in self.failing_paths:
                result[batch_id] = {
                    "Status": 404,
                    "Headers": {},
                    "Content": {"Errors": [f"Not found: '{path}'."]},
                }
                continue
            web_id, template_name, _ = self.elements[path]
            result[batch_id] = {
                "Status": 200,
                "Headers": {},
                "Content": {
                    "WebId": web_id,
                    "Path": path,
                    "TemplateName": template_name,
                },
            }
        self.ancestor_requests.append(paths)
        return result

    def _values(self, batch_query: dict) -> dict:
        result = {}
        lookups = []
        for batch_id, request in batch_query.items():
            url = urlparse(request["Resource"])
            web_id = url.path.split("/")[-2]
            name_filter = parse_qs(url.query)["nameFilter"][0]
            lookups.append(f"{web_id}|{name_filter}")
            if f"{web_id}|{name_filter}" in self.failing_values:
                result[batch_id] = {
                    "Status": 400,
                    "Headers": {},
                    "Content": {"Errors": ["Lookup failed"]},
                }
                continue
            path, (_, _, values) = next(
                (path, element)
                for path, element in self.elements.items()
                if element[0] == web_id
            )
            result[batch_id] = {
                "Status": 200,
                "Headers": {},
                "Content": {
                    "Items": [
                        {
                            "Path": f"{path}|{name}",
                            "Value": (
                                value
                                if isinstance(value, dict)
                                else {"Value": value, "Good": True}
                            ),
                        }
                        for name, value in values.items()
                        if name == name_filter
                    ]
                },
            }
        self.value_requests.append(lookups)
        return result


def _search_ancestor_metadata(
    asset_framework: _AncestorAssetFramework,
    metadata_attributes: dict,
    max_returned_metadata_items_per_call: int = 150,
) -> dict[str, dict]:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "element_template": "Reactor",
            "metadata_attributes": metadata_attributes,
            "max_returned_metadata_items_per_call": max_returned_metadata_items_per_call,
        }
    )
    with patch("requests.Session.post", side_effect=asset_framework.post):
        series_metadata = list(source.search(SeriesSearch("Test")))
    return {
        metadata.series.tags["series name"]: {
            field_name: metadata.get_field_by_name(field_name)
            for field_name in metadata_attributes
        }
        for metadata in series_metadata
    }


def test_search_metadata_attributes_of_ancestors(caplog) -> None:
    asset_framework = _AncestorAssetFramework()
    with caplog.at_level(logging.WARNING):
        values = _search_ancestor_metadata(
            asset_framework,
            {
                "material": "Material",
                "country": {"attribute": "Country", "template_name": "Plant"},
                "parent country": {"attribute": "Country", "level": -2},
                "grandparent country": {"attribute": "Country", "level": -3},
                "own material": {"attribute": "Material", "level": -1},
                "company": {"attribute": "Name", "level": 3},
                "plant country": {"attribute": "Country", "level": 4},
            },
        )
    assert values == {
        "Reactor01": {
            "material": "Steel",
            "country": "USA",
            "parent country": "Texas",
            "grandparent country": "USA",
            "own material": "Steel",
            "company": "TSAI Group",
            "plant country": "USA",
        },
        "Reactor02": {
            "material": "Stainless steel",
            "country": "Belgium",
            "parent country": "Belgium",
            "grandparent country": None,
            "own material": "Stainless steel",
            "company": "TSAI Group",
            "plant country": "Belgium",
        },
        "Reactor03": {
            "material": None,
            "country": "Belgium",
            "parent country": "Belgium",
            "grandparent country": None,
            "own material": None,
            "company": "TSAI Group",
            "plant country": "Belgium",
        },
    }
    assert caplog.text == ""


def test_search_metadata_attributes_of_ancestors_once() -> None:
    asset_framework = _AncestorAssetFramework()
    _search_ancestor_metadata(
        asset_framework,
        {
            "country": {"attribute": "Country", "template_name": "Plant"},
            "parent country": {"attribute": "Country", "level": -2},
        },
    )
    assert asset_framework.ancestor_requests == [
        [
            f"{ANCESTOR_DATABASE_PATH}\\TSAI",
            f"{ANCESTOR_DATABASE_PATH}\\TSAI\\Antwerp",
            f"{ANCESTOR_DATABASE_PATH}\\TSAI\\Houston",
            f"{ANCESTOR_DATABASE_PATH}\\TSAI\\Houston\\Line1",
        ]
    ]
    assert sorted(asset_framework.value_requests[0]) == [
        "L1|Country",
        "P1|Country",
        "P2|Country",
    ]


def test_search_metadata_attributes_of_ancestors_cached() -> None:
    asset_framework = _AncestorAssetFramework()
    values = _search_ancestor_metadata(
        asset_framework,
        {"country": {"attribute": "Country", "template_name": "Plant"}},
        max_returned_metadata_items_per_call=2,
    )
    assert values["Reactor03"]["country"] == "Belgium"
    assert len(asset_framework.value_requests) == 2
    assert len(asset_framework.ancestor_requests) == 1


def test_search_metadata_attributes_of_missing_ancestor(caplog) -> None:
    asset_framework = _AncestorAssetFramework()
    with caplog.at_level(logging.WARNING):
        values = _search_ancestor_metadata(
            asset_framework,
            {
                "site": {"attribute": "Country", "template_name": "Site"},
                "group": {"attribute": "Country", "level": -5},
                "below": {"attribute": "Country", "level": 7},
                "plant": {"attribute": "Missing", "template_name": "Plant"},
            },
        )
    for element_values in values.values():
        assert element_values == {
            "site": None,
            "group": None,
            "below": None,
            "plant": None,
        }
    assert caplog.text == ""


def test_search_metadata_attributes_of_failing_ancestor(caplog) -> None:
    asset_framework = _AncestorAssetFramework(failing_paths=["TSAI\\Houston\\Line1"])
    with caplog.at_level(logging.WARNING):
        values = _search_ancestor_metadata(
            asset_framework,
            {
                "material": "Material",
                "country": {"attribute": "Country", "template_name": "Plant"},
            },
        )
    assert values["Reactor01"] == {"material": "Steel", "country": None}
    assert values["Reactor02"] == {"material": "Stainless steel", "country": "Belgium"}
    assert "Failed to look up element" in caplog.text
    assert "Line1" in caplog.text


def test_search_metadata_attributes_first_found(caplog) -> None:
    asset_framework = _AncestorAssetFramework()
    with caplog.at_level(logging.WARNING):
        values = _search_ancestor_metadata(
            asset_framework,
            {
                "nearest country": [
                    {"attribute": "Country", "template_name": "Line"},
                    {"attribute": "Country", "template_name": "Plant"},
                ],
                "company": [
                    {"attribute": "Name", "level": -4},
                    {"attribute": "Name", "level": -3},
                ],
            },
        )
    assert values["Reactor01"] == {"nearest country": "Texas", "company": "TSAI Group"}
    assert values["Reactor02"] == {
        "nearest country": "Belgium",
        "company": "TSAI Group",
    }
    assert caplog.text == ""
    assert len(asset_framework.value_requests) == 1


def test_search_metadata_attributes_first_found_not_good() -> None:
    asset_framework = _AncestorAssetFramework()
    values = _search_ancestor_metadata(
        asset_framework,
        {"country": ["Country", {"attribute": "Country", "level": -2}]},
    )
    assert values["Reactor01"]["country"] == "Texas"
    assert values["Reactor02"]["country"] == "Belgium"
    assert values["Reactor03"]["country"] is None


def test_search_metadata_attributes_first_found_failing_ancestor(caplog) -> None:
    asset_framework = _AncestorAssetFramework(failing_paths=["TSAI\\Houston\\Line1"])
    with caplog.at_level(logging.WARNING):
        values = _search_ancestor_metadata(
            asset_framework,
            {
                "country": [
                    {"attribute": "Country", "level": -2},
                    {"attribute": "Country", "level": -3},
                ],
                "material": ["Material", {"attribute": "Country", "level": -2}],
            },
        )
    assert values["Reactor01"] == {"country": None, "material": "Steel"}
    assert values["Reactor02"] == {"country": "Belgium", "material": "Stainless steel"}
    assert "Line1" in caplog.text


def test_search_metadata_attributes_first_found_failing_value(caplog) -> None:
    asset_framework = _AncestorAssetFramework(failing_values=["L1|Country"])
    with caplog.at_level(logging.WARNING):
        values = _search_ancestor_metadata(
            asset_framework,
            {
                "country": [
                    {"attribute": "Country", "level": -2},
                    {"attribute": "Country", "template_name": "Plant"},
                ],
            },
        )
    assert values["Reactor01"]["country"] is None
    assert values["Reactor02"]["country"] == "Belgium"
    assert "Lookup failed" in caplog.text


@pytest.mark.parametrize(
    "metadata_attribute",
    [
        {},
        {"attribute": ""},
        {"attribute": "Country", "templateName": "Plant"},
        {"attribute": "Country", "template_name": ""},
        {"attribute": "Country", "level": 0},
        {"attribute": "Country", "level": 1},
        {"attribute": "Country", "level": 2},
        {"attribute": "Country", "level": True},
        {"attribute": "Country", "level": "1"},
        {"attribute": "Country", "template_name": "Plant", "level": -2},
        [],
        [["Country"]],
        ["Country", {"attribute": "Country", "level": 0}],
    ],
)
def test_search_invalid_metadata_attribute(metadata_attribute) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "element_template": "Reactor",
            "metadata_attributes": {"country": metadata_attribute},
        }
    )
    with pytest.raises(InvalidSourceException):
        list(source.search(SeriesSearch("Test")))


PLANT_PATH = "\\\\vm-ts-pi\\Timeseer\\TSAI Houston"
MISSING_PATH = "\\\\vm-ts-pi\\Timeseer\\TSAI Nowhere"

ELEMENTS_BY_PATH = {
    PLANT_PATH: (
        {
            "WebId": "P1",
            "Name": "TSAI Houston",
            "Description": "Plant Houston",
            "Path": PLANT_PATH,
            "TemplateName": "Plant",
            "CategoryNames": [],
            "Links": {
                "Attributes": "https://pi.example.org/piwebapi/elements/P1/attributes",
                "Database": DATABASE_URI,
            },
        },
        [
            {
                "WebId": "P1_1",
                "Name": "Active",
                "Description": "",
                "Path": f"{PLANT_PATH}|Active",
                "Type": "Double",
                "DefaultUnitsNameAbbreviation": "",
                "DataReferencePlugIn": "PI Point",
                "CategoryNames": ["Status"],
                "Step": True,
                "Span": 1.0,
                "Zero": 0.0,
            },
            {
                "WebId": "P1_2",
                "Name": "Capacity",
                "Description": "",
                "Path": f"{PLANT_PATH}|Capacity",
                "Type": "Double",
                "DefaultUnitsNameAbbreviation": "",
                "DataReferencePlugIn": "PI Point",
                "CategoryNames": [],
                "Step": False,
                "Span": 100.0,
                "Zero": 0.0,
            },
        ],
    ),
    "\\\\vm-ts-pi\\Timeseer\\TSAI Houston\\Reactor01": (
        {
            "WebId": "R1",
            "Name": "Reactor01",
            "Description": "Reactor Houston",
            "Path": "\\\\vm-ts-pi\\Timeseer\\TSAI Houston\\Reactor01",
            "TemplateName": "Reactor",
            "CategoryNames": ["Production"],
            "Links": {
                "Attributes": "https://pi.example.org/piwebapi/elements/R1/attributes",
                "Database": DATABASE_URI,
            },
        },
        BATCH_RESPONSE["GetAttributes"]["Content"]["Items"][0]["Content"]["Items"],
    ),
}


def _element_path_response(batch_query: dict, database_uri: str) -> dict:
    result = {}
    for batch_id, request in batch_query.items():
        if not batch_id.startswith("GetElement"):
            continue
        index = batch_id.removeprefix("GetElement")
        url = urlparse(request["Resource"])
        assert url.path == "/piwebapi/elements"
        path = parse_qs(url.query)["path"][0]
        if path not in ELEMENTS_BY_PATH:
            result[batch_id] = {
                "Status": 404,
                "Headers": {},
                "Content": {"Errors": [f"Not found: '{path}'."]},
            }
            result[f"GetAttributes{index}"] = {
                "Status": 409,
                "Headers": {},
                "Content": f"The following ParentIds did not complete successfully: {batch_id}.",
            }
            continue
        element, attributes = ELEMENTS_BY_PATH[path]
        element = copy.deepcopy(element)
        element["Links"]["Database"] = database_uri
        attributes_request = batch_query[f"GetAttributes{index}"]
        assert attributes_request["Parameters"] == [
            f"$.{batch_id}.Content.Links.Attributes"
        ]
        category = parse_qs(urlparse(attributes_request["Resource"]).query).get(
            "categoryName"
        )
        result[batch_id] = {"Status": 200, "Headers": {}, "Content": element}
        result[f"GetAttributes{index}"] = {
            "Status": 200,
            "Headers": {},
            "Content": {
                "Items": [
                    attribute
                    for attribute in attributes
                    if category is None or category[0] in attribute["CategoryNames"]
                ]
            },
        }
    return result


def mocked_requests_element_paths(*args, **kwargs):
    if args[0] == f"{WEB_API_URI}batch":
        return MockResponse(_element_path_response(kwargs["json"], DATABASE_URI), 207)
    raise Exception(args[0])


def mocked_requests_element_paths_other_database(*args, **kwargs):
    if args[0] == f"{WEB_API_URI}batch":
        return MockResponse(
            _element_path_response(
                kwargs["json"], "https://pi.example.org/piwebapi/hacker"
            ),
            207,
        )
    raise Exception(args[0])


@patch("requests.Session.post", side_effect=mocked_requests_element_paths)
def test_search_element_paths(_post, caplog) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "element_template": "Reactor",
            "element_paths": [PLANT_PATH, MISSING_PATH],
            "attributes_as_fields": False,
        }
    )
    with caplog.at_level(logging.WARNING):
        series_metadata = list(source.search(SeriesSearch("Test")))
    assert [metadata.series.tags["series name"] for metadata in series_metadata] == [
        "Active",
        "Capacity",
    ]
    active = series_metadata[0]
    assert active.series.tags["element"] == "TSAI Houston"
    assert active.series.tags["__id__"] == "P1_1"
    assert active.get_field_by_name("Plant") == "TSAI Houston"
    assert active.get_field_by_name("Reactor") is None
    assert active.get_field_by_name("Path") == f"{PLANT_PATH}|Active"
    assert active.get_field(fields.Description) == "Plant Houston"
    assert MISSING_PATH in caplog.text


@patch("requests.Session.post", side_effect=mocked_requests_element_paths)
def test_search_element_paths_attribute_filter(_post) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "element_paths": list(ELEMENTS_BY_PATH),
            "attribute_names": ["Active", "Status|Active"],
        }
    )
    series_metadata = list(source.search(SeriesSearch("Test")))
    assert [metadata.series.tags["__id__"] for metadata in series_metadata] == [
        "P1_1",
        "A1_1",
    ]


@patch("requests.Session.get", side_effect=mocked_requests_get)
@patch("requests.Session.post", side_effect=mocked_requests_element_paths)
def test_search_element_paths_attribute_category(_post, _get) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "element_paths": list(ELEMENTS_BY_PATH),
            "attribute_category": "Status",
        }
    )
    series_metadata = list(source.search(SeriesSearch("Test")))
    assert [metadata.series.tags["__id__"] for metadata in series_metadata] == [
        "P1_1",
        "A1_1",
        "A1_4",
    ]


@patch("requests.Session.get", side_effect=mocked_requests_get)
@patch("requests.Session.post", side_effect=mocked_requests_element_paths)
def test_search_element_paths_pagination(post, _get) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "element_paths": [*ELEMENTS_BY_PATH, MISSING_PATH],
            "max_returned_metadata_items_per_call": 2,
        }
    )
    series_metadata = list(source.search(SeriesSearch("Test")))
    assert len(series_metadata) == 7
    assert [len(call.kwargs["json"]) for call in post.call_args_list] == [4, 2]


@patch("requests.Session.post", side_effect=mocked_requests_element_paths)
def test_search_element_paths_empty(post) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "element_template": "Reactor",
            "element_paths": [],
        }
    )
    assert list(source.search(SeriesSearch("Test"))) == []
    assert post.call_count == 0


@patch(
    "requests.Session.post", side_effect=mocked_requests_element_paths_other_database
)
def test_search_element_paths_other_database(_post) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "element_paths": [PLANT_PATH],
        }
    )
    with pytest.raises(ElementInOtherDatabaseException):
        list(source.search(SeriesSearch("Test")))


RATE_LIMIT_ERROR = {"Status": 429, "Content": {"Errors": ["Rate limit reached."]}}


def _error_response(status_code: int) -> requests.Response:
    response = requests.Response()
    response.status_code = status_code
    return response


def _rate_limited_attributes_response() -> dict:
    response = copy.deepcopy(BATCH_RESPONSE)
    response["GetAttributes"]["Content"]["Items"][0] = RATE_LIMIT_ERROR
    return response


def mocked_requests_rate_limited(*args, **kwargs):
    if args[0] == f"{WEB_API_URI}batch":
        return _error_response(429)
    raise Exception(args[0])


def mocked_requests_unavailable(*args, **kwargs):
    if args[0] == f"{WEB_API_URI}batch":
        return _error_response(503)
    raise Exception(args[0])


@pytest.mark.parametrize(
    "failure",
    [
        _error_response(429),
        MockResponse(_rate_limited_attributes_response(), 207),
    ],
)
@patch("requests.Session.get", side_effect=mocked_requests_get)
def test_search_backs_off_when_rate_limited(
    _get, failure, throttle_sleeps: list[float]
) -> None:
    source = from_config({"database_uri": DATABASE_URI, "element_template": "Reactor"})
    with patch(
        "requests.Session.post",
        side_effect=[failure, failure, MockResponse(BATCH_RESPONSE, 200)],
    ) as post:
        series_metadata = list(source.search(SeriesSearch("Test")))
    assert len(series_metadata) == 10
    assert post.call_count == 3
    assert throttle_sleeps == [1, 2]


@patch("requests.Session.post", side_effect=mocked_requests_rate_limited)
def test_search_stops_backing_off(post, throttle_sleeps: list[float]) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "element_template": "Reactor",
            "throttle_backoff_count": 2,
            "query_retry_count": 2,
            "query_retry_delay": 0,
        }
    )
    with pytest.raises(requests.HTTPError):
        list(source.search(SeriesSearch("Test")))
    assert post.call_count == 3
    assert throttle_sleeps == [1, 2]


@patch("requests.Session.post", side_effect=mocked_requests_rate_limited)
def test_search_without_backoff(post, throttle_sleeps: list[float]) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "element_template": "Reactor",
            "throttle_backoff_count": 0,
        }
    )
    with pytest.raises(requests.HTTPError):
        list(source.search(SeriesSearch("Test")))
    assert post.call_count == 1
    assert throttle_sleeps == []


@pytest.mark.parametrize(
    "failure",
    [
        _error_response(503),
        requests.exceptions.ReadTimeout("timed out"),
        requests.exceptions.ConnectionError("connection reset"),
    ],
)
@patch("requests.Session.get", side_effect=mocked_requests_get)
def test_search_retries_transient_failure(_get, failure) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "element_template": "Reactor",
            "query_retry_count": 1,
            "query_retry_delay": 0,
        }
    )
    with patch(
        "requests.Session.post",
        side_effect=[failure, MockResponse(BATCH_RESPONSE, 200)],
    ) as post:
        series_metadata = list(source.search(SeriesSearch("Test")))
    assert len(series_metadata) == 10
    assert post.call_count == 2


@patch("requests.Session.post", side_effect=mocked_requests_unavailable)
def test_search_stops_retrying(post) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "element_template": "Reactor",
            "query_retry_count": 2,
            "query_retry_delay": 0,
        }
    )
    with pytest.raises(requests.HTTPError):
        list(source.search(SeriesSearch("Test")))
    assert post.call_count == 3


@patch("requests.Session.post", side_effect=mocked_requests_unavailable)
def test_search_without_retries(post) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "element_template": "Reactor",
        }
    )
    with pytest.raises(requests.HTTPError):
        list(source.search(SeriesSearch("Test")))
    assert post.call_count == 1


@patch("requests.Session.post", side_effect=mocked_requests_post)
def test_search_does_not_retry_invalid_request(post) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "element_template": "Reactor",
            "element_category": "Invalid",
            "query_retry_count": 2,
            "query_retry_delay": 0,
        }
    )
    with pytest.raises(BatchRequestFailedException):
        list(source.search(SeriesSearch("Test")))
    assert post.call_count == 1


@patch("requests.Session.post", side_effect=mocked_requests_post)
def test_search_retries_enumeration_values(_post) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "element_template": "Reactor",
            "query_retry_count": 1,
            "query_retry_delay": 0,
        }
    )
    with patch(
        "requests.Session.get",
        side_effect=[_error_response(503), MockResponse(PHASES_RESPONSE, 200)],
    ) as get:
        series_metadata = list(source.search(SeriesSearch("Test")))
    assert len(series_metadata) == 10
    assert get.call_count == 2


def test_search_element_paths_retries_rate_limited_element(
    throttle_sleeps: list[float],
) -> None:
    def post(*args, **kwargs):
        response = _element_path_response(kwargs["json"], DATABASE_URI)
        if len(responses) == 0:
            response["GetElement0"] = RATE_LIMIT_ERROR
        responses.append(response)
        return MockResponse(response, 207)

    responses: list[dict] = []
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "element_paths": [PLANT_PATH],
            "attributes_as_fields": False,
        }
    )
    with patch("requests.Session.post", side_effect=post):
        series_metadata = list(source.search(SeriesSearch("Test")))
    assert [metadata.series.tags["series name"] for metadata in series_metadata] == [
        "Active",
        "Capacity",
    ]
    assert len(responses) == 2
    assert throttle_sleeps == [1]


SHARED_POINTS = {"A2_2": "A1_2"}


def _point_url(attribute_web_id: str) -> str:
    return (
        f"{WEB_API_URI}points/P_{SHARED_POINTS.get(attribute_web_id, attribute_web_id)}"
    )


def _with_points(response: dict) -> dict:
    response = copy.deepcopy(response)
    attributes = response["GetAttributes"]["Content"]["Items"]
    if "GetElements" in response:
        attributes = [
            attribute
            for element_attributes in attributes
            for attribute in element_attributes["Content"]["Items"]
        ]
    for attribute in attributes:
        if attribute["DataReferencePlugIn"] == "PI Point":
            attribute.setdefault("Links", {})["Point"] = _point_url(attribute["WebId"])
    return response


def _point_attribute_response(batch_query: dict) -> dict:
    result = {}
    for batch_id, request in batch_query.items():
        path = urlparse(request["Resource"]).path
        match = re.fullmatch(r"/piwebapi/points/P_(\w+)/attributes/(\w+)", path)
        assert match is not None
        point_id, attribute_name = match.groups()
        if attribute_name == "pointsource":
            result[batch_id] = {
                "Status": 200,
                "Headers": {},
                "Content": {"Value": f"source of {point_id}"},
            }
        elif point_id == "A1_6":
            result[batch_id] = {
                "Status": 404,
                "Headers": {},
                "Content": {"Errors": ["No point attribute named 'location1' exists."]},
            }
        elif point_id == "A2_6":
            result[batch_id] = {
                "Status": 500,
                "Headers": {},
                "Content": {"Errors": ["Lookup failed"]},
            }
        else:
            result[batch_id] = {"Status": 200, "Headers": {}, "Content": {"Value": 1}}
    return result


def mocked_requests_point_attributes(*args, **kwargs):
    if args[0] == f"{WEB_API_URI}batch":
        batch_query = kwargs["json"]
        if "GetElements" in batch_query:
            return MockResponse(_with_points(BATCH_RESPONSE), 200)
        if "GetElement" in batch_query:
            return MockResponse(_with_points(BATCH_ATTRIBUTE_CATEGORY_RESPONSE), 200)
        assert kwargs["timeout"] == 10
        return MockResponse(_point_attribute_response(batch_query), 207)
    raise Exception(args[0])


def mocked_requests_point_attributes_timeout(*args, **kwargs):
    if args[0] == f"{WEB_API_URI}batch":
        if "GetElements" in kwargs["json"]:
            return MockResponse(_with_points(BATCH_RESPONSE), 200)
        raise requests.exceptions.ReadTimeout("Read timed out")
    raise Exception(args[0])


@patch("requests.Session.get", side_effect=mocked_requests_get)
@patch("requests.Session.post", side_effect=mocked_requests_point_attributes)
def test_search_point_attributes(post, _get, caplog) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "element_template": "Reactor",
            "point_attributes": ["pointsource", "location1"],
        }
    )
    with caplog.at_level(logging.WARNING):
        series_metadata = list(source.search(SeriesSearch("Test")))
    assert len(series_metadata) == 10

    assert len(post.call_args_list) == 2
    assert len(post.call_args_list[1].kwargs["json"]) == 9 * 2

    metadata = {
        metadata.series.tags["__id__"]: metadata for metadata in series_metadata
    }
    assert metadata["A1_1"].get_field_by_name("pointsource") == "source of A1_1"
    assert metadata["A1_1"].get_field_by_name("location1") == 1
    assert metadata["A2_2"].get_field_by_name("pointsource") == "source of A1_2"
    assert metadata["A1_6"].get_field_by_name("pointsource") == "source of A1_6"
    assert metadata["A1_6"].get_field_by_name("location1") is None
    assert metadata["A2_6"].get_field_by_name("pointsource") == "source of A2_6"
    assert metadata["A2_6"].get_field_by_name("location1") is None
    assert "Lookup failed" in caplog.text
    assert "P_A1_6" not in caplog.text


@patch("requests.Session.post", side_effect=mocked_requests_point_attributes)
def test_search_by_category_point_attributes(_post) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "attribute_category": "Validation Series",
            "point_attributes": ["pointsource"],
        }
    )
    series_metadata = list(source.search(SeriesSearch("Test")))
    assert [
        metadata.get_field_by_name("pointsource") for metadata in series_metadata
    ] == ["source of A1", "source of A2"]


@patch("requests.Session.get", side_effect=mocked_requests_get)
@patch("requests.Session.post", side_effect=mocked_requests_point_attributes)
def test_search_point_attributes_of_selected_attributes(post, _get) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "element_template": "Reactor",
            "attribute_names": ["Level"],
            "point_attributes": ["pointsource"],
        }
    )
    series_metadata = list(source.search(SeriesSearch("Test")))
    assert len(series_metadata) == 2
    assert sorted(
        urlparse(request["Resource"]).path
        for request in post.call_args_list[1].kwargs["json"].values()
    ) == [
        "/piwebapi/points/P_A1_3/attributes/pointsource",
        "/piwebapi/points/P_A2_3/attributes/pointsource",
    ]


@patch("requests.Session.get", side_effect=mocked_requests_get)
@patch("requests.Session.post", side_effect=mocked_requests_point_attributes)
def test_search_point_attributes_in_batches(post, _get) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "element_template": "Reactor",
            "point_attributes": ["pointsource", "location1"],
            "max_returned_metadata_items_per_call": 5,
        }
    )
    series_metadata = list(source.search(SeriesSearch("Test")))
    assert len(series_metadata) == 10
    assert [len(call.kwargs["json"]) for call in post.call_args_list[1:]] == [
        5,
        5,
        5,
        3,
    ]


@patch("requests.Session.get", side_effect=mocked_requests_get)
@patch("requests.Session.post", side_effect=mocked_requests_point_attributes_timeout)
def test_search_point_attributes_timeout(_post, _get, caplog) -> None:
    source = from_config(
        {
            "database_uri": DATABASE_URI,
            "element_template": "Reactor",
            "point_attributes": ["pointsource"],
        }
    )
    with caplog.at_level(logging.WARNING):
        series_metadata = list(source.search(SeriesSearch("Test")))
    assert len(series_metadata) == 10
    for metadata in series_metadata:
        assert metadata.get_field_by_name("pointsource") is None
    assert "Read timed out" in caplog.text


@patch("requests.Session.get", side_effect=mocked_requests_get)
@patch("requests.Session.post", side_effect=mocked_requests_point_attributes)
def test_search_without_point_attributes(post, _get) -> None:
    source = from_config({"database_uri": DATABASE_URI, "element_template": "Reactor"})
    series_metadata = list(source.search(SeriesSearch("Test")))
    assert len(series_metadata) == 10
    assert post.call_count == 1
