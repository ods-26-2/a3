#!/usr/bin/env python3
"""Offline A3 evidence update for the installed 04/12 interface-final release.
Only whitelisted A3 source files are modified. B6 vendor and operational state are untouched.
Use --check before apply, --verify after, --rollback BACKUP for code only.
Optional --snapshot-state archives the stopped A3 container's actual persistent mounts.
"""
import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import shutil
import stat
import tempfile
import zlib
import subprocess
import tarfile

BASE = 'db77a364 + A3 interface-final update (04/12/2026)'
MANIFEST = {'pages/clips.py': {'old': '42f11be5921c7e7e948dae969b4b5032ab75795f47f6e65f830301f6d10dad1d',
                    'new': '7e5329e07609d9c15b259bc6763fe6e4aec3de9633b3fee5e85ffdbee5d294ab',
                    'data': 'eNqlWktv5MYRPs/8io58IJkdz2q1i4UjR0GUtQyvH6uFtOuLIBA9ZM8MVxz2mE1KK8sCcsoPCHLKKY9DkAA++RAgx+if+Jfkq+puvmYkG8hFIru7uqvr+VVxdnZ2Dp8KdZmlqkiUmJX6yqhyX8xLZZYi1/qiXk/ETNdFqlJxJbNqItT7dZ4lWSWWmal0mSUyFzJJlDHTnZ2dcbZa67IS2oznpV6JVFaqylZKuHH/PhH091tdKE9hqlLJVY6NpcGLJU80JgtVVGY6ex4Tnzpe5/JalX7DUoG3Mh7MWmrc5TIDZ9Mkz9ZxIiuZ64UnvJR5RtzENDlYfyHnFzJOdDHPmvULVcV2fKZ1BW7lOiYCVZoBNQ5ZZMViQF+qRJfpBP9TmVQDEvMsbrTg1oeyTJbZpYrnusQkZDARiVxXdalYCSqpVBobXZcJBpyuxqNSfVNnpfIUpSKBxKaSVW0mwtSzFSkRXGfzaxbWTCYX2LkuIckqTpaaGJo0RhHncqZyDKxkeRFflbpYTERm9ETUdZbGlXpfRePxOFVzrwqSp4nXcqHCaH88MtW0yqpchcELTCgjUiWYOW2CiKfpVpkuwuD02T6fe/evIslgBZCDWzoVL3Rh6rzCqCwqcK9hosLc/V2LNZ4gR5mS3ai1LPG0ApGaDvafB59qDO+Lm4H4wuhWfCe+IOVi8gFF24WfvXnzGuu0mWKpKi5DOFF8+iym8fh3h6dH8duTL3cmYqcg9qwV1OBK70S3zJI4gIFPDVwGbLFu1Hh0oa4xHsinjSXEl3vBeJTNBU0VuhJZIQwkOjJnGDnH6puAxRPsiyCYiOCdnuHxFRwGL+zD7atROV+5HVFlqcv21ZkbBj6VuaGRhSpUKUl0GNzFgDUmR3JLsgXndBnmZzzC+Xw1jJ4xM+fMPg1nhm9AhFBgSmNne+fTFO9sJaOLrIBzqAx/5jUZOXbCIrptZz8M0hYYrcprIoO9k1lg3FJN7XsY0RzOdsRWTCA/oCOYkAWLQ2kssO4T2Al/opUgnWk35UmVd+m8RHp0bvBBQufJ9554ZinPAvKm4Py8t6zRJa0Mg0JfShcaZDBxZ0buUKP2H6C1Um8p1PtErStxxP+geIrFGHOSpgAWBodPH58+I3M7XsM87v5BRs4+7R1XzGW+1DWWzK3g4yw9uIHcbz8WN9X1WoXYMprGcQE/jeNbdsjklrY8Ojk5Pgl+hvL8FNuwlTSFVd55DKsrkDkQg8kcyUtD8ivOAp4hOo0OknWlsQqunodmutbrdilNxc4yJtYroogtmokQnJpjftE953IPQdPgEDcbRNZpt84R7/5lzLf2b3zRhsrxXazrakjTLlojAlPmIf4Gq/y9beyhsG03C4OXn4hUuzgrTvdwVXjzwZZjJyLNjJzlKj3o+WTHt6Mp4mW2DiMkwStVhlZcAz1CWJ6bfe/f03pNyTjkiQM/PbFI5MCGKG+67pV1755d8DpwoauNXJ7TTiw7f/TE50WmJnuh9IWVZeU8Yl4XCS2eiF/KcmGiDT7v5SUa9yNLN0JsxgcXzDwBAnwYNBbXBImopfbnd+Xy/12+DaWDQOtE0erCgoewlU07ZaX0UxHkp5x2LoZ21eSLnnf1zJyF40bY3b0Pbyy0gnZj3kA5qnSscWTNoNWCffCGPJ3VVUVYxeORUjwWwFYAk9/iObEQp4AjUYikYHcQrMsM4On65/gPBRV69hx5w3uAo+0bEd0H4s1SwYPkguAQtADAboQu8muR1iWJS0I9CTFPqfZjYptBNHEBVHWZ6dq0KewD2t9iPBQDS/ydikNhsE+OU+o8x2RZFwR4TL2CFCqcTgA+B0pKfX7GRr+FGD1XISgoyJTXB7vTj0hF5Ipeb2tZqNzigxEYhZFv4AvWqZsbggw73McZJM4pM2oxAt6yYq7DbjY7fSbUinZgHAnwebioZZliQJM41hosWFxXrgA2IThVLOuV7OZAoNRsIQnh3/2VRD9DsUHS0E6ggIPWbhiljgY3HlO6hbyKXvy0fmNNYspvIcJt2J92KaprRY7C3vOUIldGIiKONXJ66ViG+j+RZjnTuKvQtaD1JUo3Ld6+pSRBFKJSplINBrfMe1ZdIOFj2bs7pUjYmPT4oRgBNq9kWUAUfDWKDBHb3hdKrYXOYXzMglgpiFBaPbA84VfiKqsAPCpBpWTlDLwuuNjJVMr7WMQvuI4QwGSLjAhzMh/LN6f1rMrcBr7mmnYCpQu4lEs3irSwKYvaG3s84+kaO2wqn6/4Nqk2XFXf/YCyGs+5TiRs+sff/0nMqXIRbUHhDM9fXkhrtRTaS53W1o5nuf6mVlQYWT3xme8MDvSccCUpqbq32eO+CG5r/eu4jeQN7y6Gd1ZEXZvo1V9HDDII79HD2Y6X0M451VVNdWYnrabcbDgY1SU0V2AmAuHL4u57mLSwgzLv7EGhE3WerLB0oxw8RQVGcvJ0QD8dUlee0flkFLaasz4Bke4MtwuOG39rN7z7Z1ueIo68XZGXtWidmgJqBg+rq1Jz8gB1q9USrodAumrQGbNQKpvPMXl59z3CNSvXVebOWqnEHFTwXQdsY4qvOAapg8rTmps6EJNPdY89160FIlLnZHkQW64KF4l2eNOdcxTLqTJJmcEwQmWiqU/BdFL//P1eKH5F11xS3GzjKVLnWkPPlyoXVOMLjkO+O3Dc8Rt2m9zKaq4zIddyQdKn03091B7lInfrSJwOuzccHhZ4wOj7HbZlEnLfY+J0z7nGXZUnXAllnWLkaKiET2yNRyXJ+b5IwDJgBCFBJrulxR61W9A50++bXgr0C6eh3oIJBI6zhzPw5IsEgm4s/PJOcCEcgbfQcRJNiD8C/nOHnexEfGO3vI1vvP3g0em5xZXkXbwDe0cVE0Y8yOVqBgFeyryGW8+DG366Ff/9N25tjz3joXMGdzsrlWYyJsxEzZMXX758TQ0T8YgjVxgQ3ctXL45PTo7eHIuwvUvEV+edSG7sCe7eRNNzOKO5edmY7uHTPnHjP5Y+4FhGmoAGPM/Qx7nVLmnGn+hN2KcvHuS14hEYOVELMAwvXxEyQPI3mptUFhN0DL25F+EK6+8cQgoyTpHc/W1Fvv/10cnzxp8cG573YYQOTiQ3V2cZdTyRxlMXhbwwOFvsBx4PcYbwm/ENtqWJXiT9nGALNc9IVC7s2qArfvzDH/0w/MUNfof0ss7KlkLRqzJtoL4nPaa6jSn7fp1lGPtsT2e0M3lQr+Pr1/ugKH590DSnp4W+Cn1/elpXiZOz22qo6eATz5FdAUb3HT4hltsEQF1URGwo2dTvFAQv7v4C9VaqcF0UCqWNVjvFxuGszFxxYatgSAX7PejyXzPqSZBEgHY69K3fWI/tOb0GDt3m8t3axUkh6lRLlmBbWxlHerPyoHtL+qGtXAea/Kzfiw47FWiPysmJEo8jiai30CaiZuGGxo4JLaXqUueXqraCCU0k3iHnUNKsWHKppjH2T+qj4ISKRqYAKqVc+V4zGaXkWOqSB7XKoXWFQFggva86qYuzbEcDvYzo7rDB66stxQUnKRjCghPiVJxaT1b9YAfWhXbVvnAX8Ii9n7rs0RNvQoQnAKXJBJ1DlWHw2TDDEi7lcqDbkw82fHB/4MyNtxBdiRLBuYYLdq44Mrbe8HjJpWeqOJ0LpYpqJg5mHRdS5ESUE9Xdf6irRTUvh9niPt/6SlOLv2zDykae7LTDzFJfxb5THnWbGn6Q2hpvylqNux3MZpIpfBnxcB3RgWujxkb6FcQWxNTcYhMQbQMyo9GGLbSlQdAJFbz0od5OW5J2mjrk7JuG5IxVlla3Xbt2fZPtFtR4xKHQbbGO60oqTLGXhdDcKVxZ2EcIuqlVxendD9zZo+iJNa1vUDaF1XCUJGeH2shmGrAAhPnKov+MC2Vsn9GupV6taZvXz7dZVhuB3TGASuCxoPV9s/Jx83nQjaq+UTj4ijeMp62h2R6Zo4o2YMDdn3MkNWmjNPhi+X0s2ngxl9SsaJyut27ahweDVibNeUUTBPQNOIciYqC4fk9rVBsVI81aYJssVXLBuPatkT0V2EgXerAEpfV7FhzVKLymPA/zhu2WQnIISBR1bOQC4Zqkbpl1ZchoJddrta0d7o8ebN1s4HnSazYkxPuXp8fio+e7TzjgzmsDRGpTK5Ynasldi4Ngb3fv+YdP9j7c/ejN3t7+k1/t7+5+uPsUfy0/ruQYCuSFHVaZQCk/sFjcFvoySE7Amtm3kkPfqis+X65qsFu7yaWGlstOuTxhsWZF2quyvJysTdM2sW0Ax96+B37sv0BFzec1dyUXrDDglU7NOSt//73Arem5+ZFJdL5EVECgR6TZsArcCH7fXId+mEB9gDaydT9/eZ/yPfXOx/TM6PB+6BeJDuMMrfqcU2/Ad9I324v9L3Dt3bxaYc6t/mxAoxty9jONfBvh2uLTf3xom6HtVz2LrtwrHeyxGZkCEbgpV9ZMRF3m/KForv3Hxol7w0zgCp2HofNvHkDOPgrBdpZKcvw/agN+C2ZlE1/aquIYrKsVfWq3gBRlgyuVm7rBvduaQhqjsatDApzkHi+lWfaqBv583ynwm3P74LDb7XG/3aD+bJY+9iVY0d3UAxRKFYe8u/Ihis8r7C8VyE+sH7cY5TIzZM3IaBX//gNJsK3u2I3opm2ToF9xtnnXFZz9xb747HQFnTsxHJB1Suz3yk53MH+v7uIkAANZdvhuMLEIfYnTRR1RP8Xxz0coDQwYdJ7fYKJR+zuTDvAfEt3/Sdt9UWtnux+/xKMD8WS81U0fgjb3YBs7Qfym+ors9czWaQ6gst65pDsPb+BLt1FPozZZtz2PgD9FBaevDl+ffnb8Jmi0i5S9UCE2cGrx8WT7L5/swv8BZVH0cQ=='},
 'pages/alerts.py': {'old': '314191e282fba1bd3a42b4974ce4ea8a7d373b80fd63a7f15ffff0f24ac65ce5',
                     'new': '47e4629934d75e83e15e66c7eae314ad13b062113ecf934c13b065df9accd2fc',
                     'data': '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'},
 'services/s4_evidence.py': {'old': None,
                             'new': '1f3baa21182e7fe51ebc88b0288e0e4304791984761effdc2f69f35213e19238',
                             'data': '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'},
 'components/b6_video_player_frontend/bridge.js': {'old': 'dc9005e64c0319f9daedbd08796a2924b0dbbb9e72acb09587e4f1cc48f79a21',
                                                   'new': '7160d0e45f7d7f938c225111db045ff916b598453929063a2f6c8f2948b63813',
                                                   'data': 'eNqNVE1vGjEQvfMrJpestyImUVQORLRKqlSNVJQqbXONzHoAt157a3uhZMN/73i9mwCnHhB4Pp7nvXlmNILrS5g7JZcI1ujtBG7G/ALWaKR1UFpZawSHpVDGQ22KlTBLlHygysq6AA3cr9Fpsf1GH3Swg4WzJWR8NB8/2ZR6qtoc/+Wzq0FhjQ/gCR6mwMK2wiEsFGrp6dzscph+gI2iyze8Eg5N4JX1YYbeiyWyRvnvwaEotepjk+BqwkhInPMEthtC9i7L+/uctYHwpS3qMmIuMdxqjD9vtneSZeLybD4+S3O+daUz9RncHPJkDVUE0gTdnZwctg9B1MHGuslCaI87wtMYQAsffjod4Wqt32JfUC1X4TW8IJGDsgbqSoqAKctyaAYAoxHMUPjaIYQVgjLB0VpU0U06pEFpyleao7XCTbumVbqDLRDlXBS/QVtb5ZwgE9NVP8NMhBUvxV92cX4+7E7KsPH7/lSg0izKGTW8sbWRyiw/aUXXPWBBg/KEledEG0AtgPXg0+ke35xMFWpnYtGBCqk6hqNJWOb7fU88hs9OlJ0kpHOTaqPAu8E+kfu5R7d+Xd0DevWMfZDtC0uthy3cph8tR8p2XhRS3tKbCF+VD0hbZ1mZ7EdjYExE3zYd4TbAva1dgXBCtA8MDS8vqYXTGOIjj85tq/aoUp2MTtwTKfETbhkfyls/byME2ex6vSOgXbSlfK0k2qc62q67gdaVwenpcfqk2w45NHkN9gx7WHvVZrtHra2QjzHD+u6Y3nWjXDsntlz59pu1MEGVqOnh5Pk+xAyDiHR+dNmj2ojp8E+NPlwbVYr4QFovHC8zeuHYN4Wl/yrTGlTIbfSNqNQjOk8gk4vY8V/Q/wAuUMrI'},
 'components/b6_video_player_frontend/index.html': {'old': '86b1ec85ea15852dbb134ecfc61f6372f3d66d3a0262ac9775d499e6288157f0',
                                                    'new': 'f32f919232457a9635f9b836da9c9051a7cea3a4c4389cfe8934573d6110e638',
                                                    'data': 'eNpNkUFuhDAMRfdzijSj7iYDqFJbQcKiR+gNQmwgbUiiEGDoaO7ewLRVN5b99eVnffMHcCquHkkfB1PzrRIjbSeoj+ztnSYJJdR8wCiJ6mUYMQo6xZa90h/VygEFnTUu3oVIiXI2ok2uRUPsBeCsFbJ9OGmro5aGjUoaFAWtD3yMq8F6A58aB+t1kKHTtswrLwG07VLnZgytcUvZawC0VSPVZxfcZKE85lgUxUulnHGhPLZtezvKJ9Y8M2/kiuG6c8sizx+rQV7Y35j7S/WLInKKrmrchY36a0M2LgAGlpQbz+4H8mwP4sC3I2sOeiYaBP3PSoFkSa/5qIL2kWy5Cjo4mAxSMgYl6DlrgoYOzx/j5r4bU3Nfmu1POHwDu6yMtQ=='},
 'tests/test_a3_evidence_update.py': {'old': None,
                                      'new': 'b6f9521c234e941368d11be59473e34bcb7411509df1abedbab671afddfedee4',
                                      'data': 'eNrFWetv4joW/zz9K6J+STIb6Ity+xBaMS1zi6bbIsqMdsQiyyQGPA1xJjZ9bMX/vuc4cR4UOnTulVaVSmIfH5/n7xw7u7u7t5NJyCNmJWyaMCm5iCx/xvx7eW5Fwgr5A7O+0Mk99axL4d+zxLNEYvk0VouEWb6Yz2kUyPru7u4On8ciUdYPKSLzLKR5kj9DrtiReVVsHk94yMz7IuJKMal2JomYWwFVTPE5s7JZ8+5Z+D9goaLp439FxNIlMVWzkI/Nih68phOGc30O4ptpoPbN/IIHZhifG+mwZMkD95k0U7JB2AMPWOQzi0qL7ezs+CGV0upkowPYQzr5bvh6QSVzz3Y+BGwC/NTX2JEsnODIB3yoq3lstXJTwBLciibPlzxhvhLJs+OeW5qSBsFFyGi0SFngyrqfDriGWyKEAnaoeUEU0TnLKWZcIlcgyhfs2eyBRYpkU/XMTbZZ4lNFQzGtLskGXxGz6AEItW3rAfeVIySO8UREnvVit49I51vnZkCuuneD2/530msPruwzqRKnLJ7rAb8PSH1x3e2Ri/agfX375ypxJoPrWUh5d/u1f9Eh3Uv7zP7W6TftnMeX9ucvbfLp9nZwN+i3e+Su0weCO6ATaeCfne6fHtqe5tIgV4NBj3xq33XI1/41EM2Uis/29gztwcn+SaNgjnJddvslsVIDgWDSzkTrNUm/c3Hbv+ze/JkKCM6tPbCkWds/sJeehX5MWp9pKAtPgdXqUtFEbYyAlEIU7mc88FJSoWaYpvo5ZFPqP2cvPkR6y3JQWB3pjutaE8hmYvHISmg0ZU7DzRlG4hGoTerhq2NSrr5Qfk4nM9SAECkxhtlHrmYm7+u+iCII6qqnMZOCMebDh2BcZ0/MXyjm2Bf9TnvQsQbtT9cdix4RHaLSSSMVdBh0/j2wev3uv9r979aXzndQTywSn5k5VFfLVBpAY7KAUJUNxPQ5FDQgiFZ6yLVR5g9oj9SUmqX5lWiioZNbOouyYfo7Al87JdtDhsxrLOZrCDKH3IAVi8mRNkHFBt0biNSB1b0Z3BYmsL61r7927px/etmfa3sOipMJW/aHx+pcCse40vVQ03qwmMfSebFzg0kI3lTDpVv43g85QtOLbWwOVLnqOFkM+TikzQvGtc+qu9ZyvIYhCIFAto7dLMFZFKxZ8Y/1KyybPcUAi/LtJQF9lq0Ds8OMyhmRM3p43IS0o/bHZsOzgZRTop5jBmOIMPYyx0dI9vdrjbubUaAZFsYYFYq+Isq0HwEXLSBBYbeSMmFxSJ+1nBIq9ZyiPQBl7gaQNLhSSjplZq1WBeAtTkSw8FkCQz0I3CIAqohZJE4KaiadgcFiHHI5Y+uchtNpPtlnL4hvIgl4NE25l+FO20yhXL3r9ndARJRMSK5wzznE4sHh/v7+crmTFk2spCSTdLqgSbBSQKH+skR1fi5oCDPKYXXxGIGEGWAMc++VcrOUhSPQ66VKk04sc/hKi5kY/0DsYh4o83OBQqETnm0NYEns6/RN4a4Qq085WNP5RsMF6ySJSFywWijEvYFwLY8GHWCRLSKRUMSnYcgCxy1bAXoD9Uyg1yITCs1CABJMIB1mJIb/0KswQhN/Bt1aYSJWz4YIjWOItwK9hnkgjrbU1EsYNHwReUBtWi/ajQvwl337xU5zA16Go6V79soxVaVhe9cbbr2thOaKsMkEZlsDyCGxUNqWjinftuu+Zf3ymlX7oyjrIqmwGxSDNJbKspdtV3JQ6g0QPgE3hY8ARCQDc6ndljBUUZJH6IamJa7/J1cVbJeVKN7KfSWZzt+7YO0mmAAY9cQXi0h5h3+rqi8fP+b7e6vYrpNwiYH7WzmsY6gUBVhCyByFLjtXH6hW51J5qvCDJKg7diETzsLA06qlzUchegnPXM+pVBDPHmMFwWFTsbwykGv6om55a0pS1o5sZYttNDP2RypPa3WmtVpWLJeWtTxNtHIG+4uKAgkJ0ofsjULA6sCdY99qeOqaA+MYPNBDvErpUln18pI2rNaxkVcpZMZJPNKbaQcZPTNOlRJrGkLo91fJispZmRjmE+nWqyUVuOkDxFIX7ldM36jWa5qyo33X/U3RTEGHI12v17kEgd4Mnz7kN2yfB9B7fZUZvPBTOYayawmSLZYYOJgyuCMwnscaiaGTDLnPFURsHINNS5mKm7U2bn5uiTBogS30eNb//crEpiVd7myZUuMFDwOjigM7Yqz586C1Zmq1yV8Dx7Cy5K9hKSpH2SlmpQjeCNWNnHIn6FV5bLFJjlQjby1MGkc9Ug65jmU2Yo/gGOrDHMIW+ikCLgkBKzKsoaDte+vluQVcW1X4L9r4EiiibwIm/VYFqgpaYDPM30bLzcUpD2GoQq+KU7m1LidTaQLqkGf9B9PnHX3RcF3hWye3t6lCAt1oOTJ9wAYJ0EAJj+HgrvF+RT+cdb3VNXDqGDOiDzMr9M7hftOz8e5M7M3jhmnj1qC5Cfc8kFKVMMxy1byqpr9oMmgylQTgUQ33R3V8gd9qjpQ84m301da7HKzbBZyxyU9ru9KXpxKJvrZ5wqrzZrO6zI43eFp9tUcpHSORZySfGCTGkwgkIIeKXcq8bQK/HJxlvHds3fxaKTm43Pvrx6vVevIqWrY8X034EyD5wzFYR4MP1MUJTyBys4bdHLPKIMSDln3YDI5O2cSvNU6DZu24cXJcGx+PT2vjg0ajeXo49ik9wAtSH4knJ8esGRwc1k6O/eNawz+itZNgwmr0ZN8/Ccbj8R9/jO2/cnP2vluj7OD/e7dG5vIquzbKKuPaRrt6fwKWWObIjDVsMya/gnmN8LgGEWvD4a1aJFeLOYaEu6lWbT4R+oskQTJ/JvCrwIog3nCjPC/+atr6m9I2y9hfJeucRsAYUuSBQ83UsZrlLl0EXL2/SOpWe9sy+QZTzUdbgdVTWXIvVK6SioPBW1dFSx2e3c9d6Ck9g2JbemdFJq+kLoBw8ZrKOqfJfZrlTvU09rdsWLbLK04hi96+bnDxLFxy/jjhwZQhYM8Yn84AtxgLxtS/L9yOnyBa+isQIfhdiRAXckCK8IE5bj2mKLiEmnRu/ZAtJ/uiI+axiHBib9wkuioTxGjovyZgGAWO3ku3rv+QNvKjAVHsSTkramHniCzrU6Y+wVkefXsRcuDcRwxz66nYNuBKpY3EdXxiOem01Wq1rJBKdaVfXSttHfSq9c2qn4gwvNrMO+V7O9YYnkDF0Q9aezdluwPbE4LfywhptWwCecYjQuyz4gMiDIC+/wP6sgcn'}}
ANCHORS = {'services/clip_catalog.py': ['4ba568951e97875de7a43b5823a4d8824ff0c3b757de238f8a80c7e1f7c50b98'],
 'services/clips.py': ['7afd30e05ac54559aedd1fa6d62b646b2a05fa2281b3e85a67f8417e6069f63a'],
 'services/event_history.py': ['ab83504dec8465517f4707888e9dabdebbe38b3e6204ca29c91e536a1a183ef6'],
 'services/kafka_rpc.py': ['beaccd64d9ad674039719b3144bf294dd4f5c515006a17bc8a6d5abcc35e13e5'],
 'components/b6_video_player.py': ['dbfb40888416926a6e9a90e4bb895b0093c9b1ca1d1544c5034e000d64f48d18'],
 'components/b6_video_player_frontend/b6_overlay_player.js': ['41fe3c4cb007fc52cfa424e278ed62a5515a9bd49ab8e59c8688b7ce9a860901'],
 'services/s1_integration.py': ['8034299cf03acc30b696479d5f2b78f99e946e6ec3728b2e02b991ac1828c874']}

def digest(data):
    return hashlib.sha256(data).hexdigest()


def current(path):
    if path.is_symlink():
        raise RuntimeError(f'Refusing symbolic link: {path}')
    if not path.exists():
        return None
    if not path.is_file():
        raise RuntimeError(f'Not a regular file: {path}')
    return digest(path.read_bytes())


def target(root, name):
    path = root / name
    if any(p.is_symlink() for p in [path, *path.parents] if p != root and root in p.parents):
        raise RuntimeError(f'Refusing symbolic link in {name}')
    if not path.parent.is_dir() or not path.resolve().is_relative_to(root):
        raise RuntimeError(f'Invalid target: {name}')
    return path


def write_atomic(path, data, mode):
    fd, tmp = tempfile.mkstemp(prefix='.a3-ui-', dir=path.parent)
    try:
        with os.fdopen(fd, 'wb') as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.chmod(tmp, mode)
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


def replace_all(root, expected, desired):
    # Read and verify everything before modifying any file.
    paths = {n: target(root, n) for n in MANIFEST}
    problems = [n for n, p in paths.items() if current(p) != expected[n]]
    if problems:
        raise RuntimeError('Source mismatch; no changes made: ' + ', '.join(problems))
    old = {n: (p.read_bytes(), stat.S_IMODE(p.stat().st_mode)) if p.exists() else (None, 0o644) for n,p in paths.items()}
    changed = []
    try:
        for n, p in paths.items():
            data, mode = desired[n]
            changed.append(n)
            if data is None:
                p.unlink()
            else:
                write_atomic(p, data, mode)
    except BaseException:
        for n in reversed(changed):
            data, mode = old[n]
            p = paths[n]
            if data is None:
                if p.exists():
                    p.unlink()
            else:
                write_atomic(p, data, mode)
        raise


def inspect_installation(root):
    if (root/'preview_local.py').exists() or (root.parent/'preview_manifest.json').exists() or (root/'services/preview_runtime.py').exists():
        raise RuntimeError('Local preview cannot be used in production.')
    paths = {n: target(root, n) for n in MANIFEST}
    actual = {n: current(p) for n,p in paths.items()}
    old = {n: actual[n] if 'alt_old' in item and actual[n] == item['alt_old'] else item['old'] for n,item in MANIFEST.items()}
    new = {n: item['new'] for n,item in MANIFEST.items()}
    bad_anchors = [n for n,hashes in ANCHORS.items() if current(target(root,n)) not in hashes]
    if bad_anchors:
        raise RuntimeError('Protected runtime/deployment source differs from verified base: ' + ', '.join(bad_anchors))
    if actual == new:
        return paths, actual, old, new, 'installed'
    if actual != old:
        raise RuntimeError('Source mismatch; no changes made: ' + ', '.join(n for n in actual if actual[n] != old[n]))
    return paths, actual, old, new, 'base'


def apply(root):
    paths, actual, old, new, state = inspect_installation(root)
    if state == 'installed':
        print('Already installed; no files changed.')
        return
    desired = {}
    for n, item in MANIFEST.items():
        data = zlib.decompress(base64.b64decode(item['data']))
        if digest(data) != item['new']:
            raise RuntimeError(f'Installer payload integrity error: {n}')
        if n.endswith('.py'):
            compile(data, n, 'exec')
        elif n.endswith('.json'):
            json.loads(data)
        desired[n] = (data, stat.S_IMODE(paths[n].stat().st_mode) if paths[n].exists() else 0o644)
    backup = Path(tempfile.mkdtemp(prefix='A3_evidence_backup_', dir=root.parent))
    for n,p in paths.items():
        if p.exists():
            destination = backup / n
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(p, destination)
    (backup/'manifest.json').write_text(json.dumps({'base': BASE, 'root': str(root), 'old': old, 'new': new}, indent=2), encoding='utf-8')
    print(f'BACKUP_CODIGO={backup}', flush=True)
    replace_all(root, old, desired)
    print('A3 evidence update applied to:')
    for n in MANIFEST:
        print('  '+n)
    print('Verified protected files; no Kafka, Git, Docker, .env, SQLite, B6 vendor or operational data changes.')


def rollback(root, backup):
    _, _, _, _, state = inspect_installation(root)
    if state != 'installed':
        raise RuntimeError('Rollback requires the fully installed version.')
    backup = backup.resolve()
    meta = json.loads((backup/'manifest.json').read_text(encoding='utf-8'))
    old = meta.get('old', {})
    if set(old) != set(MANIFEST) or any(old[n] not in (item['old'], item.get('alt_old', item['old'])) for n,item in MANIFEST.items()):
        raise RuntimeError('Invalid original code manifest.')
    new = {n: item['new'] for n,item in MANIFEST.items()}
    if meta != {'base': BASE, 'root': str(root), 'old': old, 'new': new}:
        raise RuntimeError('Backup does not match this installation and installer.')
    desired = {}
    for n in MANIFEST:
        p = backup/n
        if current(p) != old[n]:
            raise RuntimeError(f'Backup integrity mismatch: {n}')
        desired[n] = (p.read_bytes(), stat.S_IMODE(p.stat().st_mode)) if p.exists() else (None, 0o644)
    replace_all(root, new, desired)
    print('Original code restored. Operational data unchanged.')


def snapshot_state(root, container):
    """Optional independent state backup; never starts/stops or changes Docker."""
    result = subprocess.run(['docker','inspect',container], check=True, capture_output=True, text=True, timeout=20)
    info = json.loads(result.stdout)[0]
    if info['State']['Running']:
        raise RuntimeError('Stop only the A3 app with docker compose stop app before snapshot; registry remains untouched.')
    labels = info.get('Config', {}).get('Labels') or {}
    if labels.get('com.docker.compose.service') not in (None, 'app'):
        raise RuntimeError('Container is not the A3 app Compose service.')
    workdir = labels.get('com.docker.compose.project.working_dir')
    if workdir and Path(workdir).resolve() != root:
        raise RuntimeError('The Compose project working directory does not match the requested safety_app.')
    mounts = {m['Destination']: m for m in info.get('Mounts', [])}
    required = ('/app/data','/app/db','/app/logs','/app/videos')
    paths = {}
    for destination in required:
        m = mounts.get(destination)
        if not m or m.get('Type') not in ('bind','volume'):
            raise RuntimeError('Persistent mount not confirmed: '+destination+'. No snapshot made; inspect runtime manually.')
        source = Path(m['Source']).resolve(strict=True)
        if not source.is_dir():
            raise RuntimeError('Expected mounted directory: '+str(source))
        if root.parent.is_relative_to(source):
            raise RuntimeError('Backup destination would be inside a source mount: '+str(source))
        paths[destination.rsplit('/',1)[1]] = source
    # Include additional persistent mounts rather than silently ignoring custom deployment data.
    for destination,m in mounts.items():
        if destination in required:
            continue
        if m.get('Type') not in ('bind','volume'):
            continue
        source = Path(m['Source']).resolve(strict=True)
        if not (source.is_dir() or source.is_file()) or root.parent.is_relative_to(source):
            raise RuntimeError('Unsafe extra mount for backup: '+destination)
        paths['extra_mounts/'+destination.lstrip('/')] = source
    # Explicitly refuse known configured state paths outside persistent mounts.
    env = dict(item.split('=',1) for item in info.get('Config',{}).get('Env',[]) if '=' in item)
    for name in ('A3_EVENT_HISTORY_PATH','A3_CLIP_CATALOG_PATH','A3_LOG_DIR','A3_VIDEO_DIR','A3_HTTP_ZONES_DIR','A3_MANUAL_ZONES_DIR','A3_S3_STORE_PATH','A3_RISK_POLICY_PATH'):
        value = env.get(name,'').strip()
        if not value:
            continue
        path = Path(value) if Path(value).is_absolute() else Path('/app')/value
        path = Path(os.path.normpath(str(path)))
        if not any(path == Path(d) or path.is_relative_to(Path(d)) for d in mounts):
            raise RuntimeError('Configured state outside persistent mounts: '+name+'; back it up before recreating A3.')
    # Detect unexpected writes to /app outside persistent mounts (old container layer).
    diff = subprocess.run(['docker','diff',container], check=True, capture_output=True, text=True, timeout=40).stdout
    unexpected=[]
    for line in diff.splitlines():
        if len(line)<3 or line[0] not in 'ACD': continue
        path=Path(line[2:])
        if not path.is_relative_to('/app') or path == Path('/app'): continue
        if any(path == Path(d) or path.is_relative_to(Path(d)) or Path(d).is_relative_to(path) for d in mounts): continue
        if '__pycache__' in path.parts or path.suffix in ('.pyc','.pyo'): continue
        unexpected.append(str(path))
    if unexpected:
        raise RuntimeError('Unexpected changes outside persistent mounts in the old container; preserve them before recreation: '+', '.join(unexpected[:20]))
    for name in ('.env','docker-compose.yml','docker-compose.shared.yml'):
        path = root/name
        if path.is_file(): paths['configuration/'+name]=path
    if 'configuration/.env' not in paths:
        raise RuntimeError('.env not found; confirm the real Compose directory before backup.')
    size = 0
    for p in paths.values():
        if p.is_file(): size += p.stat().st_size
        else:
            for folder, dirs, names in os.walk(p, followlinks=False):
                for n in names:
                    f=Path(folder)/n
                    if not f.is_symlink() and f.is_file(): size+=f.stat().st_size
    if shutil.disk_usage(root.parent).free < size + 64*1024*1024:
        raise RuntimeError('Insufficient free space for complete state snapshot.')
    backup = Path(tempfile.mkdtemp(prefix='A3_state_backup_',dir=root.parent))
    archive=backup/'operational_state.tar.gz'
    try:
        with tarfile.open(archive,'w:gz',compresslevel=3) as tar:
            for name,p in paths.items():
                print(f'Backing up {name} from {p}',flush=True)
                tar.add(p,arcname=name,recursive=True)
        os.chmod(archive,0o600)
        # Read every archive member to verify compression integrity.
        with tarfile.open(archive,'r:gz') as tar:
            for member in tar:
                if member.isfile():
                    f=tar.extractfile(member)
                    while f.read(1024*1024): pass
        (backup/'mounts.json').write_text(json.dumps({k:str(v) for k,v in paths.items()},indent=2),encoding='utf-8')
        os.chmod(backup/'mounts.json',0o600)
        print(f'BACKUP_DADOS={backup}',flush=True)
    except BaseException:
        print(f'INCOMPLETE_BACKUP={backup}; do not recreate app before successful backup.',flush=True)
        raise


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('app',type=Path)
    actions=parser.add_mutually_exclusive_group()
    actions.add_argument('--rollback',type=Path)
    actions.add_argument('--check',action='store_true')
    actions.add_argument('--verify',action='store_true')
    actions.add_argument('--snapshot-state',action='store_true')
    parser.add_argument('--container',default='a3_monitoring_app')
    args=parser.parse_args()
    root=args.app.resolve(strict=True)
    if not (root/'docker-compose.yml').is_file() or not (root/'main.py').is_file():
        parser.error('Expected existing safety_app directory.')
    try:
        if args.snapshot_state:
            snapshot_state(root,args.container)
        elif args.rollback:
            rollback(root,args.rollback)
        elif args.check or args.verify:
            _,_,_,_,state=inspect_installation(root)
            if args.verify and state!='installed':raise RuntimeError('Evidence update not installed.')
            print(f'CHECK_OK: {state}; {len(MANIFEST)} update files; {len(ANCHORS)} protected dependency files. No changes made.')
        else:
            apply(root)
    except Exception as exc:
        parser.exit(1,f'ERROR: {exc}\n')

if __name__=='__main__':main()
