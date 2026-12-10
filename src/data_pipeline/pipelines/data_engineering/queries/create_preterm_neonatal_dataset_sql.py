"""SQL builder for derived.preterm_neonatal_dataset.

This used to be a database VIEW over derived.admissions / derived.discharges.
A view pins the columns and types of those tables, so the pipeline's
DROP COLUMN / ALTER COLUMN TYPE / table-rebuild steps failed while it existed.
It is now a plain table rebuilt after the source tables have finished updating.

Source columns can disappear between runs (all-null columns are dropped), so
the query is generated from the columns that currently exist; a missing
optional column becomes NULL instead of failing the whole build.
"""

TARGET_TABLE = "preterm_neonatal_dataset"
TEMP_TABLE = "preterm_neonatal_dataset_new"

REQUIRED_ADMISSION_COLUMNS = ("facility", "uid", "DateTimeAdmission.value", "Gestation.value")
REQUIRED_DISCHARGE_COLUMNS = ("facility", "uid")

YES_VALUES = ("Y", "YES", "TRUE", "1")
NO_VALUES = ("N", "NO", "FALSE", "0")

GENDER_MAP = [
    (("F", "FEM", "FEMALE"), "Female"),
    (("M", "MALE"), "Male"),
    (("AMBG", "NS", "NOT SURE", "AMBIGUOUS"), "Ambiguous"),
]

TYPE_BIRTH_MAP = [
    (("S", "SINGLE"), "Single"),
    (("TW1", "1ST TWIN"), "1st Twin"),
    (("TW2", "2ND TWIN"), "2nd Twin"),
    (("TR1", "1ST TRIPLET"), "1st Triplet"),
    (("TR2", "2ND TRIPLET"), "2nd Triplet"),
    (("TR3", "3RD TRIPLET"), "3rd Triplet"),
    (("OT", "OTHER"), "Other"),
]

MODE_DELIVERY_MAP = [
    (("SVD", "NVD"), "Normal Vaginal Delivery"),
    (("EMCS", "EMC", "EMERGENCY CS"), "Emergency Caesarean Section"),
    (("ELCS", "ELC", "ELECTIVE CS"), "Elective Caesarean Section"),
    (("CS", "C/S"), "Caesarean Section"),
]

PLACE_MAP = [
    (("HOSP",), "Hospital"),
    (("HC",), "Health Centre"),
    (("HOME",), "Home"),
    (("TBA",), "Traditional Birth Attendant"),
    (("BBA",), "Born Before Arrival"),
    (("TRANSIT",), "Born on the way to hospital"),
    (("SMCH",), "Sally Mugabe Central Hospital"),
    (("PGH",), "Parirenyatwa Group of Hospitals"),
    (("CPH",), "Chinhoyi Provincial Hospital"),
    (("BPH",), "Bindura Provincial Hospital"),
]

FACILITY_HOSPITAL_MAP = [
    (("SMCH",), "Sally Mugabe Central Hospital"),
    (("PGH",), "Parirenyatwa Group of Hospitals"),
    (("CPH",), "Chinhoyi Provincial Hospital"),
    (("BPH",), "Bindura Provincial Hospital"),
]

ADMISSION_REASON_MAP = [
    (("DUM",), "Abandoned baby"),
    (("AD",), "Abdominal distension"),
    (("AB",), "Abscess"),
    (("ABNMOV",), "Abnormal movements"),
    (("AN",), "Anaemia"),
    (("APN",), "Apnoea / Pauses in breathing"),
    (("BILIVOM",), "Bilious vomiting"),
    (("HIE",), "Birth Asphyxia/ Hypoxic Ischaemic Encephalopathy"),
    (("BT",), "Birth injury / Trauma"),
    (("BLD",), "Bleeding"),
    (("BBA",), "Born before arrival (BBA)"),
    (("BRUISING",), "Bruising"),
    (("CLEFTLIPPALATE",), "Cleft lip and/or palate"),
    (("CONSRED",), "Consciousness reduced"),
    (("CONV",), "Convulsions"),
    (("CH",), "Cord haemorrhage"),
    (("CYANOSIS",), "Cyanosis"),
    (("DHYD",), "Dehydration"),
    (("DRH",), "Diarrhoea"),
    (("DIB",), "Respiratory distress/ Difficulty breathing/ Fast breathing"),
    (("DST",), "Down syndrome / Trisomy 21"),
    (("DYSM",), "Dysmorphic features"),
    (("ED",), "Eye discharge"),
    (("DF",), "Feeding difficulty"),
    (("FEV",), "Fever"),
    (("FL",), "Floppy"),
    (("FR",), "Fractures"),
    (("GSCHIS",), "Gastroschisis"),
    (("GENSWO",), "Genitalia swollen"),
    (("IRRIT",), "Irritable"),
    (("HIVX",), "HIV exposed"),
    (("HIVU",), "HIV unknown"),
    (("ANASARCA",), "Hydrops fetalis/ Generalised swelling/ Anasarca"),
    (("HYPO",), "Hypothermia"),
    (("HYP",), "Hypoxia"),
    (("IA",), "Imperforate anus"),
    (("ICS",), "Infected umbilicus / cord stump"),
    (("IC",), "Irritable crying"),
    (("YELL",), "Yellow/Jaundiced"),
    (("ACTRED",), "Lethargy / Reduced activity"),
    (("APG",), "Low apgars"),
    (("LOWBW",), "Low birth weight (<2500 g)"),
    (("MACRO",), "Macrocephaly"),
    (("MAC",), "Macrosomia (>4000g)"),
    (("PMA",), "Meconium aspiration (suspected)"),
    (("MECEX",), "Meconium exposure (not symptomatic)"),
    (("SAFE",), "Safekeeping (mother not available)"),
    (("MYELO",), "Myelomeningocele / Spina bifida"),
    (("NECMAS",), "Neck Mass"),
    (("NE",), "Neonatal encephalopathy"),
    (("NTD",), "Neural tube defect (other)"),
    (("NBO",), "Not passing stool"),
    (("NPU",), "Not passing urine"),
    (("OMPH",), "Omphalocele/ Exomphalos"),
    (("PS",), "Pale Skin"),
    (("PREM",), "Premature (32 to 36.6 weeks)"),
    (("VPREM",), "Very Premature (28 - 31.6 weeks)"),
    (("EXPREM",), "Extremely Premature (<28 weeks)"),
    (("RASH",), "Rash"),
    (("RISKNOTSYMP",), "Sepsis risk factors (not symptomatic)"),
    (("NSEP",), "Sepsis (suspected)"),
    (("SEB",), "Syphilis exposed (not symptomatic)"),
    (("TAP",), "Talipes (club foot)"),
    (("UROUTRED",), "Urine output reduced"),
    (("VOM",), "Vomiting"),
    (("WL",), "Weight loss"),
    (("OTHSURGCONG",), "Other surgical/congenital conditions"),
    (("OTH",), "Other"),
]

DANGER_SIGNS_MAP = [
    (("NIL", "NONE", "NORM", "NORMAL"), "None"),
    (("CONV", "CONVULSIONS"), "Convulsions"),
    (("CYAN", "CYANOSIS"), "Cyanosis"),
    (("GASP", "GASPING"), "Gasping"),
    (("GRUN", "GRUNTING"), "Grunting or severe chest indrawings"),
    (("NBR",), "Noisy breathing"),
    (("STRID",), "Stridor"),
    (("WH",), "Wheeze"),
]

ANTENATAL_STEROIDS_MAP = [
    (("Y", "YES", "GIVEN", "TRUE", "1"), "Given"),
    (("N", "NO", "NOT GIVEN", "FALSE", "0"), "Not Given"),
    (("U", "UNK", "UNKNOWN", "NOT SURE", "NS"), "Unknown"),
]

HIV_RESULT_MAP = [
    (("NR", "NEGATIVE", "NON-REACTIVE"), "Negative"),
    (("R", "POSITIVE", "REACTIVE"), "Positive"),
    (("U", "UNK", "UNKNOWN"), "Unknown"),
]

YES_NO_MAP = [(YES_VALUES, "Yes"), (NO_VALUES, "No")]
YES_NO_UNKNOWN_MAP = YES_NO_MAP + [(("U", "UNK", "UNKNOWN", "NS"), "Unknown")]

OUTCOME_MAP = [
    (("DC", "DISCHARGED"), "Discharged"),
    (("NND", "NND<24", "NND>24", "DEATH", "DIED"), "Died"),
    (("ABS", "ABSCONDED"), "Absconded"),
    (("DAMA", "DCR"), "Discharged Against Medical Advice"),
    (("TRO",), "Transferred to Another Ward"),
    (("TRH",), "Transferred to Another Hospital"),
    (("DPC",), "Discharged on Palliative Care"),
    (("DDA",), "Dead on Arrival"),
]

# Facility-specific reporting start dates
REPORTING_START_DATES = [
    ("SMCH", "2021-01-01"),
    ("CPH", "2021-01-01"),
    ("BPH", "2024-10-24"),
    ("PGH", "2024-11-18"),
]

PRETERM_GESTATION_LIMIT = 37


def _lit(value):
    return "'" + str(value).replace("'", "''") + "'"


def _ident(name):
    return '"' + str(name).replace('"', '""') + '"'


class _Source:
    """Column accessors for one aliased source table; missing columns become NULL."""

    def __init__(self, alias, columns):
        self.alias = alias
        self.columns = set(columns)

    def has(self, column):
        return column in self.columns

    def raw(self, column):
        return f"{self.alias}.{_ident(column)}" if self.has(column) else "NULL"

    def text(self, column):
        return f"{self.alias}.{_ident(column)}::text" if self.has(column) else "NULL::text"

    def clean(self, column):
        return f"NULLIF(TRIM({self.text(column)}), '')"

    def upper(self, column):
        return f"UPPER(TRIM({self.text(column)}))"


def _in_list(values):
    return "(" + ", ".join(_lit(v) for v in values) + ")"


def _case(subject, mapping, otherwise):
    whens = "\n".join(
        f"            WHEN {subject} IN {_in_list(codes)} THEN {_lit(label)}"
        for codes, label in mapping
    )
    return f"CASE\n{whens}\n            ELSE {otherwise}\n        END"


def _label_or_mapped(src, base, mapping):
    """Prefer the stored label, else map the raw code, else keep the raw value."""
    value = f"{base}.value"
    return (
        f"NULLIF(TRIM({src.text(f'{base}.label')}), ''),\n"
        f"        {_case(src.upper(value), mapping, src.clean(value))}"
    )


def _coalesce(*parts):
    return "COALESCE(\n        " + ",\n        ".join(parts) + "\n    )"


def _split_codes_agg(src, column, mapping):
    """STRING_AGG over a stored multi-select value such as {A,B} / ["A","B"]."""
    return f"""(
            SELECT STRING_AGG(
                DISTINCT {_case("UPPER(TRIM(v.code))", mapping, "NULLIF(TRIM(v.code), '')")},
                ', '
            )
            FROM REGEXP_SPLIT_TO_TABLE(
                REGEXP_REPLACE(
                    COALESCE({src.text(column)}, ''),
                    '[{{}}\\[\\]"]',
                    '',
                    'g'
                ),
                ','
            ) AS v(code)
            WHERE TRIM(v.code) <> ''
        )"""


def _place_of_birth(a):
    in_values = ("IN", "INBORN") + YES_VALUES
    out_values = ("OUT", "OUTBORN") + NO_VALUES
    inborn_hospital = _case(
        f'UPPER(TRIM({a.text("facility")}))',
        FACILITY_HOSPITAL_MAP,
        f"TRIM({a.text('facility')}) || ' Hospital'",
    )
    return _coalesce(
        _label_or_mapped(a, "PlaceBirth", PLACE_MAP),
        _label_or_mapped(a, "BirthPlace", PLACE_MAP),
        f"""CASE
            WHEN {a.upper("InOrOut.value")} IN {_in_list(in_values)}
            THEN {inborn_hospital}
            WHEN {a.upper("InOrOut.value")} IN {_in_list(out_values)}
            THEN COALESCE(
                {a.clean("ReferredFrom2.label")},
                {a.clean("ReferredFrom2.value")},
                'Other Facility'
            )
            ELSE NULL
        END""",
    )


def _validate(admission_columns, discharge_columns):
    missing_a = [c for c in REQUIRED_ADMISSION_COLUMNS if c not in admission_columns]
    missing_d = [c for c in REQUIRED_DISCHARGE_COLUMNS if c not in discharge_columns]
    if missing_a or missing_d:
        raise ValueError(
            f"Cannot build derived.{TARGET_TABLE}: derived.admissions is missing {missing_a}, "
            f"derived.discharges is missing {missing_d}"
        )


def preterm_neonatal_dataset_select(admission_columns, discharge_columns):
    """The SELECT that defines the dataset, built for the columns that exist now."""
    _validate(admission_columns, discharge_columns)
    a = _Source("a", admission_columns)
    d = _Source("d", discharge_columns)

    admission_ts = f"NULLIF(TRIM({a.text('DateTimeAdmission.value')}), '')::timestamp"
    start_date = "\n".join(
        f"            WHEN {_lit(fac)} THEN TIMESTAMP {_lit(day)}" for fac, day in REPORTING_START_DATES
    )

    columns = [
        (a.raw("facility"), "Facility"),
        (a.raw("uid"), "UID"),
        (a.raw("DateTimeAdmission.value"), "Date of Admission"),
        (d.raw("DateTimeDischarge.value"), "Date of Discharge"),
        (d.raw("DateTimeDeath.value"), "Date of Death"),
        (a.raw("Gestation.value"), "Gestational Age"),
        (_coalesce(_label_or_mapped(a, "Gender", GENDER_MAP)), "Gender"),
        (_coalesce(_label_or_mapped(a, "TypeBirth", TYPE_BIRTH_MAP)), "Type of Birth"),
        (a.raw("BirthWeight.value"), "Birth Weight"),
        (_coalesce(_label_or_mapped(a, "ModeDelivery", MODE_DELIVERY_MAP)), "Mode of Delivery"),
        (_place_of_birth(a), "Place of Birth"),
        (a.raw("Apgar1.value"), "APGAR at 1 Minute"),
        (a.raw("Apgar5.value"), "APGAR at 5 Minutes"),
        (
            _coalesce(
                a.clean("AdmReason.label"),
                _split_codes_agg(a, "AdmReason.value", ADMISSION_REASON_MAP),
                a.clean("manualAdmReason.label"),
                a.clean("manualAdmReason.value"),
            ),
            "Admission Reason",
        ),
        (_coalesce(_label_or_mapped(a, "SurgCong", YES_NO_MAP)), "Surgical or Congenital Condition"),
        (a.clean("OthSurgCong.value"), "Other Surgical Conditions"),
        (a.raw("Length.value"), "Length"),
        (a.raw("OFC.value"), "Head Circumference"),
        (_coalesce(_label_or_mapped(a, "Skin", [(("NORM", "NORMAL"), "Normal")])), "Skin"),
        (
            _coalesce(
                a.clean("FeedsAdm.label"),
                a.clean("FeedsAdm.value"),
                a.clean("FFTypePl.label"),
                a.clean("FFTypePl.value"),
            ),
            "Feeds",
        ),
        (_coalesce(a.clean("RFSepsis.label"), a.clean("RFSepsis.value")), "Sepsis Risk Factors"),
        (
            _coalesce(
                a.clean("DangerSigns.label"),
                _split_codes_agg(a, "DangerSigns.value", DANGER_SIGNS_MAP),
                a.clean("DangerSignsBr.label"),
                _split_codes_agg(a, "DangerSignsBr.value", DANGER_SIGNS_MAP),
            ),
            "Danger Signs",
        ),
        (_coalesce(_label_or_mapped(a, "ANSteroids", ANTENATAL_STEROIDS_MAP)), "Antenatal Steroids"),
        (_coalesce(d.clean("MedsGiven.label"), d.clean("MedsGiven.value")), "Medication Given"),
        (a.raw("MatAgeYrs.value"), "Maternal Age"),
        (_coalesce(_label_or_mapped(a, "HIVtestResult", HIV_RESULT_MAP)), "Maternal HIV Test Result"),
        (a.raw("PAR.value"), "Parity"),
        (_coalesce(_label_or_mapped(a, "AntenatalCare", YES_NO_UNKNOWN_MAP)), "Antenatal Care"),
        (
            _coalesce(
                _label_or_mapped(d, "NeoTreeOutcome", OUTCOME_MAP),
                _label_or_mapped(d, "NeotreeOutcome", OUTCOME_MAP),
            ),
            "Neonatal Outcome",
        ),
    ]

    select_list = ",\n\n    ".join(f"{expr} AS {_ident(alias)}" for expr, alias in columns)

    return f"""SELECT
    {select_list}

FROM "derived"."admissions" a
LEFT JOIN "derived"."discharges" d
    ON a."uid" = d."uid"
    AND a."facility" = d."facility"
WHERE a."facility" IS NOT NULL
    AND NULLIF(TRIM(a."uid"::text), '') IS NOT NULL
    AND {admission_ts} >= CASE UPPER(TRIM(a."facility"))
{start_date}
        END
    AND {admission_ts} < CURRENT_DATE + INTERVAL '1 day'
    AND NULLIF(TRIM({a.text("Gestation.value")}), '')::numeric < {PRETERM_GESTATION_LIMIT}"""


def preterm_neonatal_dataset_query(admission_columns, discharge_columns):
    """Build into a temporary table, then swap it in inside one transaction.

    Readers keep seeing the previous table until the swap. The swap also removes
    the legacy VIEW of the same name, which would otherwise block the rename.
    Statements are separated by ';;' for inject_sql.
    """
    select_sql = preterm_neonatal_dataset_select(admission_columns, discharge_columns)
    return f"""DROP TABLE IF EXISTS derived.{TEMP_TABLE};;
CREATE TABLE derived.{TEMP_TABLE} AS
{select_sql};;
DO $do$
DECLARE
    existing_kind "char";
BEGIN
    SELECT c.relkind INTO existing_kind
    FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = 'derived' AND c.relname = '{TARGET_TABLE}';

    IF existing_kind = 'v' THEN
        DROP VIEW derived.{TARGET_TABLE};
    ELSIF existing_kind = 'm' THEN
        DROP MATERIALIZED VIEW derived.{TARGET_TABLE};
    ELSIF existing_kind IN ('r', 'p') THEN
        DROP TABLE derived.{TARGET_TABLE};
    END IF;

    ALTER TABLE derived.{TEMP_TABLE} RENAME TO {TARGET_TABLE};
END
$do$;;
"""
