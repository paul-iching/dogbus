#ifndef __CMN_CONF_H
#define __CMN_CONF_H

#include "cmn.h"

/* ---------------------------------------------------------------
 * INI 格式配置读取
 * --------------------------------------------------------------- */

int cfg_get_key(char *filename, char *section, char *key,
                char *defval, char *data);

int cfg_get_key_with_len(char *filename, char *section, char *key,
                         char *defval, char *data, int length);

/* ---------------------------------------------------------------
 * JSON 格式配置读取（依赖 json-c 库）
 *
 * JSON 结构约定：{"section": {"key": value, ...}, ...}
 * 当 section 为 NULL 或空串时，直接从顶层对象读取 key。
 *
 * 返回值：
 *   CMN_OK    — 找到并成功读取
 *   CMN_NOKEY — 字段不存在，已写入默认值
 *   CMN_ERROR — 文件打开或 JSON 解析失败，已写入默认值
 * --------------------------------------------------------------- */

/*
 * cfg_json_get_str — 读取字符串字段
 *   length: 含终止符的缓冲区容量（输出截断至 length-1 个字符）
 */
int cfg_json_get_str(const char *filename, const char *section,
                     const char *key, const char *defval,
                     char *data, int length);

/*
 * cfg_json_get_int — 读取整数字段
 *   兼容 JSON 数值类型和字符串数值（"42"）
 */
int cfg_json_get_int(const char *filename, const char *section,
                     const char *key, int defval, int *out);

/*
 * cfg_json_get_bool — 读取布尔字段
 *   兼容 JSON bool、0/1 整数、"true"/"false"/"1"/"0" 字符串
 */
int cfg_json_get_bool(const char *filename, const char *section,
                      const char *key, bool defval, bool *out);

/*
 * cfg_json_get_double — 读取浮点字段
 *   兼容 JSON number 类型和字符串浮点数
 */
int cfg_json_get_double(const char *filename, const char *section,
                        const char *key, double defval, double *out);

#endif /* __CMN_CONF_H */
