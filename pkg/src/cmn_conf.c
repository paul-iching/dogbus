#include "cmn_base.h"
#include "cmn_log.h"
#include "cmn_conf.h"
#include <json-c/json.h>

static void
cfg_token_copy(char *dst, const char *src)
{
    int len;
    int i, j;

    len = strlen(src);
    for (i = 0; i < len; i++) {
        if (src[i] != ' ' && src[i] != '\t') {
            break;
        }
    }

    for (j = len - 1; j >= 0; j--) {
        if (src[j] != ' ' && src[j] != '\t' && src[j] != '\n') {
            break;
        }
    }

    if (i <= j) {
        len = j - i + 1;
        strncpy(dst, &src[i], len);
        dst[len] = 0x0;
    } else {
        dst[0] = 0x0;
    }
}


int
cfg_get_key(char *filename, char *section, char *key, char *defval, char *data)
{
    FILE *fp = NULL;
    char buffer[MAX_PATH_LEN+1]={0};
    int  section_found = 0, section_len=0;
    char key_buf[MAX_KEY_LEN+1];
    int  key_found = 0;
    char value_buf[MAX_VALUE_LEN+1] = {0};
    char *pdest = NULL;

    snprintf(buffer, sizeof(buffer), "%s", filename);

    if ((fp = fopen(buffer, "r")) == NULL) {
        log_warn("fopen error, [file:%s][errno:%d]...", buffer, errno);
        strcpy(data, defval);
        return CMN_ERROR;
    }

    section_len = strlen(section);
    while (fgets(buffer, sizeof(buffer), fp) != NULL) {
        if (buffer[0] == '[') {
            if (section_found) {
                break;
            } else {
                if (strncasecmp(section, &buffer[1], section_len) == 0 && buffer[section_len + 1] == ']') {
                    section_found = 1;
                    continue;
                }
            }
        } else if (!section_found || buffer[0] == '#') {
            continue;
        }

        if ((pdest = strchr(buffer, '=')) == NULL) {
            continue;
        }
        *pdest = 0x0;
        cfg_token_copy(key_buf, buffer);

        if (strcasecmp(key, key_buf) == 0) {
            key_found = 1;
            cfg_token_copy(value_buf, pdest + 1);
            strcpy(data, value_buf);
            break;
        }
    }
    fclose(fp);

    if (!key_found) {
        strcpy(data, defval);
        return CMN_NOKEY;
    }
    return CMN_OK;
}



int
cfg_get_key_with_len(char *filename, char *section, char *key, char *defval, char *data, int length)
{
    FILE *fp = NULL;
    char buffer[MAX_PATH_LEN+1] = {0};
    int  section_found = 0, section_len = 0;
    char key_buf[MAX_KEY_LEN+1] = {0};
    int  key_found = 0, value_len = 0;
    char value_buf[MAX_VALUE_LEN+1] = {0};
    char *pdest = NULL;

    snprintf(buffer, sizeof(buffer), "%s", filename);

    if ((fp = fopen(buffer, "r")) == NULL) {
        log_warn("fopen error, [file:%s][errno:%d]...", buffer, errno);
        strcpy(data, defval);
        return CMN_ERROR;
    }

    section_len = strlen(section);
    while (fgets(buffer, sizeof(buffer), fp) != NULL) {
        if (buffer[0] == '[') {
            if (section_found) {
                break;
            }
            else {
                if (strncasecmp(section, &buffer[1], section_len) == 0 && buffer[section_len + 1] == ']') {
                    section_found = 1;
                    continue;
                }
            }
        } else if (!section_found || buffer[0] == '#') {
            continue;
        }

        if ((pdest = strchr(buffer, '=')) == NULL) {
            continue;
        }
        *pdest = 0x0;
        cfg_token_copy(key_buf, buffer);

        if (strcasecmp(key, key_buf) == 0) {
            key_found = 1;
            cfg_token_copy(value_buf, pdest + 1);
            value_len = strlen(value_buf);
            if (length > value_len) {
                strcpy(data, value_buf);
            } else {
                value_len = length - 1;
                strncpy(data, value_buf, value_len);
                data[value_len] = 0x0;
            }
            break;
        }
    }
    fclose(fp);

    if (!key_found) {
        strcpy(data, defval);
        return CMN_NOKEY;
    }

    return CMN_OK;
}

/* ================================================================
 * JSON 配置读取实现
 * ================================================================ */

/*
 * 将整个文件内容读入堆内存，调用方负责 cmn_free()。
 * 失败返回 NULL。
 */
static char *
cfg_json_read_file(const char *filename)
{
    FILE   *fp;
    long    size;
    size_t  nr;
    char   *buf;

    fp = fopen(filename, "r");
    if (fp == NULL) {
        log_warn("cfg_json_read_file: fopen(%s) failed: %s",
                 filename, strerror(errno));
        return NULL;
    }

    if (fseek(fp, 0, SEEK_END) != 0 || (size = ftell(fp)) <= 0) {
        log_warn("cfg_json_read_file: cannot determine size of '%s'", filename);
        fclose(fp);
        return NULL;
    }
    fseek(fp, 0, SEEK_SET);

    buf = cmn_alloc((size_t)size + 1);
    if (buf == NULL) {
        fclose(fp);
        return NULL;
    }

    nr = fread(buf, 1, (size_t)size, fp);
    fclose(fp);

    if (nr == 0) {
        log_warn("cfg_json_read_file: fread(%s) returned 0 bytes", filename);
        cmn_free(buf);
        return NULL;
    }
    buf[nr] = '\0';
    return buf;
}

/*
 * 解析 JSON 文件并定位到目标字段。
 *
 * 成功时：*root_out 持有根对象引用（调用方必须 json_object_put(*root_out)），
 *         返回值为目标字段的借用引用（不可单独 put）。
 * 失败时：*root_out = NULL，返回 NULL。
 */
static json_object *
cfg_json_locate(const char *filename, const char *section,
                const char *key, json_object **root_out)
{
    char        *buf;
    json_object *root;
    json_object *parent;
    json_object *val;

    *root_out = NULL;

    buf = cfg_json_read_file(filename);
    if (buf == NULL)
        return NULL;

    root = json_tokener_parse(buf);
    cmn_free(buf);

    if (root == NULL || !json_object_is_type(root, json_type_object)) {
        log_warn("cfg_json_locate: JSON parse error or not an object in '%s'",
                 filename);
        if (root != NULL)
            json_object_put(root);
        return NULL;
    }

    *root_out = root;

    /* 若 section 非空，先进入 section 子对象 */
    if (section != NULL && section[0] != '\0') {
        if (!json_object_object_get_ex(root, section, &parent) ||
            !json_object_is_type(parent, json_type_object)) {
            log_warn("cfg_json_locate: section '%s' not found in '%s'",
                     section, filename);
            return NULL;
        }
    } else {
        parent = root;
    }

    /* 在目标对象中查找 key */
    if (!json_object_object_get_ex(parent, key, &val)) {
        return NULL;
    }

    return val;
}

int
cfg_json_get_str(const char *filename, const char *section,
                 const char *key, const char *defval,
                 char *data, int length)
{
    json_object *root = NULL;
    json_object *val;
    const char  *str;
    int          ret;

    if (data == NULL || length <= 0)
        return CMN_ERROR;

    val = cfg_json_locate(filename, section, key, &root);
    if (val == NULL) {
        ret = (root != NULL) ? CMN_NOKEY : CMN_ERROR;
        if (defval != NULL)
            snprintf(data, (size_t)length, "%s", defval);
        else
            data[0] = '\0';
        if (root != NULL)
            json_object_put(root);
        return ret;
    }

    str = json_object_get_string(val);
    if (str != NULL)
        snprintf(data, (size_t)length, "%s", str);
    else
        data[0] = '\0';

    json_object_put(root);
    return CMN_OK;
}

int
cfg_json_get_int(const char *filename, const char *section,
                 const char *key, int defval, int *out)
{
    json_object      *root = NULL;
    json_object      *val;
    json_type         type;
    int               ret;

    if (out == NULL)
        return CMN_ERROR;

    *out = defval;
    val  = cfg_json_locate(filename, section, key, &root);
    if (val == NULL) {
        ret = (root != NULL) ? CMN_NOKEY : CMN_ERROR;
        if (root != NULL)
            json_object_put(root);
        return ret;
    }

    type = json_object_get_type(val);
    if (type == json_type_int) {
        *out = json_object_get_int(val);
    } else if (type == json_type_string) {
        *out = atoi(json_object_get_string(val));
    } else if (type == json_type_double) {
        *out = (int)json_object_get_double(val);
    } else {
        log_warn("cfg_json_get_int: field '%s' is not numeric in '%s'",
                 key, filename);
        json_object_put(root);
        return CMN_ERROR;
    }

    json_object_put(root);
    return CMN_OK;
}

int
cfg_json_get_bool(const char *filename, const char *section,
                  const char *key, bool defval, bool *out)
{
    json_object *root = NULL;
    json_object *val;
    json_type    type;
    const char  *s;
    int          ret;

    if (out == NULL)
        return CMN_ERROR;

    *out = defval;
    val  = cfg_json_locate(filename, section, key, &root);
    if (val == NULL) {
        ret = (root != NULL) ? CMN_NOKEY : CMN_ERROR;
        if (root != NULL)
            json_object_put(root);
        return ret;
    }

    type = json_object_get_type(val);
    if (type == json_type_boolean) {
        *out = json_object_get_boolean(val) ? true : false;
    } else if (type == json_type_int) {
        *out = json_object_get_int(val) != 0;
    } else if (type == json_type_string) {
        s    = json_object_get_string(val);
        *out = (strcasecmp(s, "true") == 0 || strcmp(s, "1") == 0);
    } else {
        log_warn("cfg_json_get_bool: field '%s' cannot be coerced to bool in '%s'",
                 key, filename);
        json_object_put(root);
        return CMN_ERROR;
    }

    json_object_put(root);
    return CMN_OK;
}

int
cfg_json_get_double(const char *filename, const char *section,
                    const char *key, double defval, double *out)
{
    json_object *root = NULL;
    json_object *val;
    json_type    type;
    int          ret;

    if (out == NULL)
        return CMN_ERROR;

    *out = defval;
    val  = cfg_json_locate(filename, section, key, &root);
    if (val == NULL) {
        ret = (root != NULL) ? CMN_NOKEY : CMN_ERROR;
        if (root != NULL)
            json_object_put(root);
        return ret;
    }

    type = json_object_get_type(val);
    if (type == json_type_double) {
        *out = json_object_get_double(val);
    } else if (type == json_type_int) {
        *out = (double)json_object_get_int(val);
    } else if (type == json_type_string) {
        *out = atof(json_object_get_string(val));
    } else {
        log_warn("cfg_json_get_double: field '%s' is not numeric in '%s'",
                 key, filename);
        json_object_put(root);
        return CMN_ERROR;
    }

    json_object_put(root);
    return CMN_OK;
}
