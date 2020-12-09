YYYY_MM_DD_HH_MM_SS_REGEX = "([0-9]{4}-(0[1-9]|1[0-2])-(0[1-9]|[1-2][0-9]|3[0-1]) (2[0-3]|[01][0-9]):[0-5][0-9]:[0-5][0-9],([0-9][0-9][0-9]))"
EMAIL_REGEX = "[a-zA-Z0-9\.\-\_]+\@[a-zA-Z0-9\.\-\_]+\.[a-zA-Z]{2,}"
SUBMISSION_FILENAME_REGEX = "^(CMECE|LCHL|ICEU|LMEC)_\{0\}_(\d{4})-(\d{2})-(\d{2})T(\d{2})(\d{2})(\d{2})_V[0-9]+$"
SUBMISSION_TIMESTAMP_REGEX = "(\d{4}-\d{2}-\d{2}T\d{2}\d{2}\d{2})"
CCP_NAME_REGEX = "^(CMECE|LCHL|ICEU|LMEC)"
TABLE_NAME_REGEX = "ti_([a-zA-Z_]+)_1"
RULESET_FILENAME_REGEX = "rules_[a-zA-Z0-9_-]+_V[0-9]+"
SUMISSION_SIGNOFF_REGEX = "(?<=[A-Z]_)(.*)(?=_\d{4})"
BOE_EMAIL_REGEX = ".*\?*(@bankofengland.co.uk)$"
XML_FOLDER_NAME_REGEX = "^{folder}\/.*"

# XML Submission regex
REFERENCE_REGEX = "(?<=[Credit|Liquidity]_[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{6}_).+?(?=\_V{1})+"
VERSION_REGEX = "[Credit|Liquidity]_[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{6}_[\w]*_V([0-9]+)"
CCPLEI_REGEX = "_([A-Z0-9]{20,20})_"
DATASET_REGEX="_(Credit|Liquidity)_"

# XSD regex
XSD_WARNING_PATTERN_REGEX=r"Error\sin\sline\s\d+\s.*:\sWarning:"

# Column name parser regex
COLUMN_NAME_REGEX = "@\((\w.*?)\)"

XML_FILE_NAME_REGEX = "(CMECE|ICEU|LMEC|LHCL)_[A-Z0-9]{20,20}_(Liquidity|Credit)_[0-9]{4}-[0-9]{2}-\w*"
