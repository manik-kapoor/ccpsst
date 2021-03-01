import unittest
import os
import json

from etl_framework.common import root
from etl_framework.common.data_access.fs import open_file
from etl_framework.common.utils.util_functions import get_file_contents
from etl_framework.common.utils.xml_utilities.general_functions import get_element_tree_from_xml_contents

from app.common.utils.column_parser import replace_values
from app.structured_zone.manifest.manifest_parser import extract_values_from_xml_as_dict
from app.structured_zone import complete_manifest_config_path

my_path = os.path.abspath(os.path.dirname(__file__))


class TestColumnParser(unittest.TestCase):

    def test_get_manifest_tag_column_values(self):
        tags_to_match = ["@(entity_name)", "@(submissionpack_reference)", "@(schemadata_xml_filename)"]
        expected_value = ["DCFAutomationBTL3Firm", "BTL3254981",
                          "S1000003365.xml"]

        values_dict = self.get_manifest_tags()
        actual_value = []
        for tag in tags_to_match:
            actual_value.append(replace_values(tag, values_dict))

        self.assertEquals(expected_value, actual_value)

    def test_get_constant_column_values(self):
        tags_to_match = ["ccp_sst", "dev"]
        expected_value = ["ccp_sst", "dev"]

        values_dict = self.get_manifest_tags()
        actual_value = []
        for tag in tags_to_match:
            actual_value.append(replace_values(tag, values_dict))

        self.assertEquals(expected_value, actual_value)

    def test_get_manipulated_column_values(self):
        tags_to_match = ["ccp_sst_@(submissionpack_reference)", "@(submissionpack_submissionpackversion,split,.,0)",
                         "@(entity_name,slice,0:3:1)"]

        expected_value = ["ccp_sst_BTL3254981", "2", "DCF"]

        values_dict = self.get_manifest_tags()
        actual_value = []
        for tag in tags_to_match:
            actual_value.append(replace_values(tag, values_dict))

        self.assertEquals(expected_value, actual_value)

    def test_get_manifest_tags(self):
        manifest_columns = ["submissionpack_submissionpackversion", "formset_label", "entity_reference",
                            "schemadata_xml_filename", "formset_name"]
        expected_value = ["2.0", "BTL3", "132456",
                          "S1000003365.xml", "BtL Phase 3"]
        values_dict = self.get_manifest_tags()
        actual_value = []
        for tag in manifest_columns:
            actual_value.append(values_dict[tag])

        self.assertEquals(expected_value, actual_value)

    def get_manifest_tags(self):
        input_file_path = os.path.join(my_path, 'resources/manifest_file_contents.xml')
        manifest_file_contents = get_file_contents(input_file_path)
        manifest_element_tree = get_element_tree_from_xml_contents(manifest_file_contents)
        manifest_config = json.loads(open_file(package_path=root, file_path=complete_manifest_config_path).read())
        return extract_values_from_xml_as_dict(manifest_element_tree, manifest_config, 'tag_value',
                                               'path_to_tag', 'tag_name',
                                               'column_name')


if __name__ == '__main__':
    unittest.main()
