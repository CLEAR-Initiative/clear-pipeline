_FORWARDED = "#mail-editor-reference-message-body"
INSO = f"body:has({_FORWARDED}) *:not(:has({_FORWARDED})):not({_FORWARDED}):not({_FORWARDED} *) {{ display: none }}"
IOM_DTM_NEWSLETTER = (
    ".mcnImageBlock, .mcnImageBlock > tbody, .mcnImageBlock > tbody > tr, .mcnImageBlockInner { display: block } "
    ".mcnFollowBlock, #canspamBarWrapper { display: none }"
)
