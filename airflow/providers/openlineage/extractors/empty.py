# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""
Extractor for EmptyOperator to support Dataset inlets and outlets.
"""
from __future__ import annotations

from airflow.providers.openlineage.extractors import BaseExtractor, OperatorLineage


class EmptyOperatorExtractor(BaseExtractor):
    """Extractor for EmptyOperator that extracts inlets and outlets as Datasets."""

    @classmethod
    def get_operator_classnames(cls) -> list[str]:
        return ["EmptyOperator"]

    def _execute_extraction(self) -> OperatorLineage | None:
        """Extract inlets and outlets from EmptyOperator."""
        # Get inlets and outlets from the operator using get_inlet_defs/get_outlet_defs
        # These methods return Dataset objects for Airflow 2.4+
        inlets = self.operator.get_inlet_defs() if hasattr(self.operator, 'get_inlet_defs') else []
        outlets = self.operator.get_outlet_defs() if hasattr(self.operator, 'get_outlet_defs') else []
        
        # Convert to OpenLineage Datasets
        inputs = []
        outputs = []
        
        # Import here to avoid circular import
        from airflow.providers.openlineage.extractors.manager import ExtractorManager
        
        for inlet in inlets:
            ol_dataset = ExtractorManager.convert_to_ol_dataset(inlet)
            if ol_dataset:
                inputs.append(ol_dataset)
        
        for outlet in outlets:
            ol_dataset = ExtractorManager.convert_to_ol_dataset(outlet)
            if ol_dataset:
                outputs.append(ol_dataset)
        
        return OperatorLineage(
            inputs=inputs,
            outputs=outputs,
        )

