"""Endpoint-scoped OData metadata discovery for Empire."""
from dataclasses import dataclass
from pathlib import Path
import hashlib
import json
import xml.etree.ElementTree as ET
from .config import EMPIRE_WATERMARK_COLUMNS

NS = {'e': 'http://docs.oasis-open.org/odata/ns/edm'}

@dataclass(frozen=True)
class EmpireEndpoint:
    source: str
    schema: str  # e.g. tablesFinance/v2.1

class EmpireMetadataEngine:
    def __init__(self, ingest_engine=None, *, decimal_precision=38, decimal_scale=18):
        if not 0 <= decimal_scale <= decimal_precision <= 38 or decimal_precision == 0:
            raise ValueError('Invalid decimal precision/scale')
        self.ingest = ingest_engine
        self.precision = decimal_precision
        self.scale = decimal_scale
        self.cache = {}

    def load_files(self, endpoint, xml_path, definitions_path=None):
        definitions = json.loads(Path(definitions_path).read_text(encoding='utf-8-sig')) if definitions_path else None
        return self.load(endpoint, Path(xml_path).read_bytes(), definitions)

    def discover(self, endpoint, *, captions=True, refresh=False):
        if endpoint in self.cache and not refresh:
            return self.get_entities(endpoint)
        if self.ingest is None:
            raise ValueError('An EmpireIngestEngine is required for live discovery')
        xml = self.ingest.get_metadata(endpoint.source, endpoint.schema)
        definitions = None
        if captions:
            url = self.ingest.api_url.rstrip('/') + f'/api/{endpoint.source}/{endpoint.schema}/entityDefinitions'
            definitions = [record for page in self.ingest._stream_pages(url, params={
                'tenant': self.ingest.tenant, 'company': self.ingest.company}) for record in page]
        return self.load(endpoint, xml, definitions)

    def load(self, endpoint, xml, definitions=None):
        root = ET.fromstring(xml)
        types, enums, aliases = {}, {}, {}
        for schema in root.findall('.//e:Schema', NS):
            namespace = schema.attrib['Namespace']
            if schema.get('Alias'):
                aliases[schema.get('Alias')] = namespace
            for t in schema.findall('e:EntityType', NS):
                types[f"{namespace}.{t.attrib['Name']}"] = t
            for t in schema.findall('e:EnumType', NS):
                enums[f"{namespace}.{t.attrib['Name']}"] = [dict(m.attrib) for m in t.findall('e:Member', NS)]
        def qualify(name):
            prefix, _, suffix = name.rpartition('.')
            return f'{aliases.get(prefix, prefix)}.{suffix}' if prefix else name
        def lineage(name):
            t = types[qualify(name)]
            return (lineage(t.get('BaseType')) if t.get('BaseType') else []) + [t]
        if isinstance(definitions, dict):
            if definitions.get('@odata.nextLink'):
                raise ValueError('Local entityDefinitions file is paginated; supply all records')
            definitions = definitions['value']
        captions = {(d['entitySetName'], d['entityName']): d for d in (definitions or []) if d.get('entitySetName') and d.get('entityName')}
        routes = {}
        for container in root.findall('.//e:EntityContainer', NS):
            for s in container.findall('e:EntitySet', NS):
                routes[s.attrib['Name']] = qualify(s.attrib['EntityType'])
        # Empire exposes company-scoped entities as navigation properties too.
        business = {}
        if 'companies' in routes:
            for t in lineage(routes['companies']):
                for nav in t.findall('e:NavigationProperty', NS):
                    typ = nav.get('Type', '')
                    if typ.startswith('Collection(') and nav.get('ContainsTarget') == 'true':
                        name, target = nav.attrib['Name'], qualify(typ[11:-1])
                        if name in routes and routes[name] != target:
                            raise ValueError(f'Conflicting entity route: {name}')
                        business[name] = target
        entities = {}
        for name, typ in sorted((business or routes).items()):
            fields, keys = {}, []
            for t in lineage(typ):
                for p in t.findall('e:Property', NS):
                    field = dict(p.attrib)
                    field['Type'] = qualify(field['Type'])
                    fields[field['Name']] = field
                key = t.find('e:Key', NS)
                if key is not None:
                    keys = [p.attrib['Name'] for p in key.findall('e:PropertyRef', NS)]
            definition = captions.get((name, typ.rsplit('.', 1)[-1]), {})

            watermark_candidates = [
                c for c in EMPIRE_WATERMARK_COLUMNS
                if c in fields
                and fields[c]['Type'] in (
                    'Edm.DateTimeOffset',
                    'Edm.DateTime',
                    'Edm.Date'
                )
            ]

            watermark = next(iter(watermark_candidates), None)

            payload = {'type': typ, 'keys': keys, 'fields': list(fields.values()),
                       'enums': {f['Type']: enums[f['Type']] for f in fields.values() if f['Type'] in enums},
                       'decimal_policy': [self.precision, self.scale]}
            entities[name] = {'entity_set_name': name, 'entity_type': typ, 'primary_keys': keys,
                              'watermark_column': watermark, 
                              'watermark_candidates': watermark_candidates,
                              'columns': list(fields.values()),
                              'schema_hash': hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest(),
                              'definition': definition}
        if not entities:
            raise ValueError('No entity sets discovered')
        self.cache[endpoint] = (entities, enums)
        return self.get_entities(endpoint)

    def get_watermark_candidates(self, endpoint, name):

        entity = self.get_entity(endpoint, name)

        columns = {
            column["Name"]: column
            for column in entity["columns"]
        }

        return [
            {
                "name": name,
                "type": columns[name]["Type"]
            }
            for name in entity.get("watermark_candidates", [])
        ]

    def get_entities(self, endpoint):
        return list(self.cache[endpoint][0])

    def get_entity(self, endpoint, name):
        return self.cache[endpoint][0][name]

    def get_primary_keys(self, endpoint, name):
        return self.get_entity(endpoint, name)['primary_keys']

    def get_watermark_column(self, endpoint, name):
        return self.get_entity(endpoint, name)['watermark_column']

    def get_enum_definitions(self, endpoint):
        return self.cache[endpoint][1]

    def get_column_captions(self, endpoint, name, language_code=1043):
        entity = self.get_entity(endpoint, name)
        columns = {p['Name'] for p in entity['columns']}
        return {p['name']: c['caption'] for p in entity['definition'].get('properties', [])
                if p['name'] in columns for c in p.get('captions', []) if c['languageCode'] == language_code}

    def get_arrow_schema(self, endpoint, name):
        import pyarrow as pa
        mapping = {'Edm.String': pa.string(), 'Edm.Guid': pa.string(), 'Edm.Boolean': pa.bool_(),
                   'Edm.Byte': pa.uint8(), 'Edm.SByte': pa.int8(), 'Edm.Int16': pa.int16(),
                   'Edm.Int32': pa.int32(), 'Edm.Int64': pa.int64(), 'Edm.Single': pa.float32(),
                   'Edm.Double': pa.float64(), 'Edm.Date': pa.date32(),
                   'Edm.DateTimeOffset': pa.timestamp('us', tz='UTC')}
        enums = self.get_enum_definitions(endpoint)
        fields = []
        for p in self.get_entity(endpoint, name)['columns']:
            typ = p['Type']
            if typ == 'Edm.Stream':
                continue  # media streams require a separate request
            if typ == 'Edm.Decimal':
                precision = int(p.get('Precision', self.precision))
                raw_scale = p.get('Scale', '0')
                scale = min(self.scale, precision) if raw_scale.lower() == 'variable' else int(raw_scale)
                dtype = pa.decimal128(precision, scale)
            elif typ in enums:
                dtype = pa.string()
            elif typ in mapping:
                dtype = mapping[typ]
            else:
                raise ValueError(f"Unsupported OData type {typ} in {name}.{p['Name']}")
            fields.append(pa.field(p['Name'], dtype, nullable=p.get('Nullable', 'true').lower() != 'false'))
        return pa.schema(fields)
