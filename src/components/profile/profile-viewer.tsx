import {
  Box,
  FormControl,
  InputAdornment,
  InputLabel,
  MenuItem,
  Select,
  styled,
  TextField,
} from '@mui/material'
import { useLockFn } from 'ahooks'
import type { Ref } from 'react'
import { useImperativeHandle, useRef, useState } from 'react'
import { Controller, useForm } from 'react-hook-form'
import { useTranslation } from 'react-i18next'

import { BaseDialog, Switch } from '@/components/base'
import { useProfiles } from '@/hooks/use-profiles'
import { createProfile, patchProfile } from '@/services/cmds'
import { mutate } from '@/services/mutate'
import { showNotice } from '@/services/notice-service'
import { version } from '@root/package.json'

import { FileInput } from './file-input'

interface Props {
  onChange: (isActivating?: boolean) => void
}

export interface ProfileViewerRef {
  create: () => void
  edit: (item: IProfileItem) => void
}

type ProfileViewerProps = Props & { ref?: Ref<ProfileViewerRef> }

const MIN_UPDATE_INTERVAL = 20
const MAX_UPDATE_INTERVAL = 86_400
const defaultProfile = {
  type: 'remote',
  name: '',
  desc: '',
  url: '',
  option: {
    with_proxy: false,
    self_proxy: false,
    allow_auto_update: true,
    version_url: '',
    update_interval_seconds: 60,
  },
}

export function ProfileViewer({ onChange, ref }: ProfileViewerProps) {
  const { t } = useTranslation()
  const [open, setOpen] = useState(false)
  const [openType, setOpenType] = useState<'new' | 'edit'>('new')
  const [loading, setLoading] = useState(false)
  const { profiles } = useProfiles()

  const fileDataRef = useRef<string | null>(null)

  const { control, watch, setValue, reset, handleSubmit, getValues } =
    useForm<IProfileItem>({
      defaultValues: defaultProfile,
    })

  useImperativeHandle(
    ref,
    () => ({
      create: () => {
        reset(defaultProfile)
        setOpenType('new')
        setOpen(true)
      },
      edit: (item: IProfileItem) => {
        reset({
          ...defaultProfile,
          ...item,
          option: {
            ...defaultProfile.option,
            ...item.option,
            version_url: item.option?.version_url ?? '',
            update_interval_seconds: Math.min(
              MAX_UPDATE_INTERVAL,
              Math.max(
                MIN_UPDATE_INTERVAL,
                item.option?.update_interval_seconds ??
                  (item.option?.update_interval == null
                    ? 60
                    : item.option.update_interval * 60),
              ),
            ),
          },
        })
        setOpenType('edit')
        setOpen(true)
      },
    }),
    [reset],
  )

  const handleOk = useLockFn(
    handleSubmit(async (form) => {
      setLoading(true)
      try {
        if (!form.type) {
          throw new Error(t('profiles.modals.profileForm.errors.typeRequired'))
        }
        if (form.type === 'remote' && !form.url) {
          throw new Error(t('profiles.modals.profileForm.errors.urlRequired'))
        }

        const option = form.option ? { ...form.option } : undefined
        if (option?.timeout_seconds) {
          option.timeout_seconds = +option.timeout_seconds
        } else if (option) {
          option.timeout_seconds = undefined
        }
        if (option) {
          option.update_interval_seconds = Number(
            option.update_interval_seconds,
          )
          option.update_interval = undefined
          option.version_url = option.version_url?.trim() ?? ''
        }
        if (option?.user_agent === '') {
          option.user_agent = undefined
        }

        const name = form.name || `${form.type} file`
        const item = {
          type: form.type,
          name,
          desc: form.desc,
          option,
          ...(form.type === 'remote' ? { url: form.url } : {}),
        }
        const isRemote = form.type === 'remote'
        const isUpdate = openType === 'edit'

        const isActivating = isUpdate && form.uid === (profiles?.current ?? '')

        // Preserve proxy settings when the remote retry succeeds through another route.
        const originalOptions = {
          ...option,
          with_proxy: form.option?.with_proxy,
          self_proxy: form.option?.self_proxy,
        }

        if (!isRemote) {
          if (openType === 'new') {
            await mutate(() => createProfile(item, fileDataRef.current), {
              id: 'create-profile',
              errorNotice: false,
            })
          } else {
            if (!form.uid) {
              throw new Error(
                t('profiles.modals.profileForm.errors.uidMissing'),
              )
            }
            await mutate(() => patchProfile(form.uid!, item), {
              id: 'patch-profile',
              errorNotice: false,
            })
          }
        } else {
          try {
            if (openType === 'new') {
              await mutate(() => createProfile(item, fileDataRef.current), {
                id: 'create-profile',
                errorNotice: false,
              })
            } else {
              if (!form.uid) {
                throw new Error(
                  t('profiles.modals.profileForm.errors.uidMissing'),
                )
              }
              await mutate(() => patchProfile(form.uid!, item), {
                id: 'patch-profile',
                errorNotice: false,
              })
            }
          } catch {
            showNotice.info(
              'profiles.modals.profileForm.feedback.notifications.creationRetry',
            )

            const retryItem = {
              ...item,
              option: {
                ...item.option,
                with_proxy: false,
                self_proxy: true,
              },
            }

            if (openType === 'new') {
              await mutate(
                () => createProfile(retryItem, fileDataRef.current),
                {
                  id: 'create-profile',
                  errorNotice: false,
                },
              )
            } else {
              if (!form.uid) {
                throw new Error(
                  t('profiles.modals.profileForm.errors.uidMissing'),
                )
              }
              await mutate(() => patchProfile(form.uid!, retryItem), {
                id: 'patch-profile',
                errorNotice: false,
              })

              await mutate(
                () => patchProfile(form.uid!, { option: originalOptions }),
                {
                  id: 'patch-profile',
                  errorNotice: false,
                },
              )
            }

            showNotice.success(
              'profiles.modals.profileForm.feedback.notifications.creationSuccess',
            )
          }
        }

        setOpen(false)
        fileDataRef.current = null

        setTimeout(() => {
          onChange(isActivating)
        }, 0)
      } catch (err) {
        showNotice.error('profiles.modals.profileForm.errors.saveFailed', err)
      } finally {
        setLoading(false)
      }
    }),
  )

  const handleClose = () => {
    try {
      setOpen(false)
      fileDataRef.current = null
    } catch (e) {
      console.warn('[ProfileViewer] handleClose error:', e)
    }
  }

  const text = {
    fullWidth: true,
    size: 'small',
    margin: 'normal',
    variant: 'outlined',
    autoComplete: 'off',
    autoCorrect: 'off',
  } as const

  const formType = watch('type')
  const isRemote = formType === 'remote'
  const isLocal = formType === 'local'

  return (
    <BaseDialog
      open={open}
      title={
        openType === 'new'
          ? t('profiles.modals.profileForm.title.create')
          : t('profiles.modals.profileForm.title.edit')
      }
      contentSx={{ width: 375, pb: 0, maxHeight: '80%' }}
      okBtn={t('shared.actions.save')}
      cancelBtn={t('shared.actions.cancel')}
      onClose={handleClose}
      onCancel={handleClose}
      onOk={handleOk}
      loading={loading}
    >
      <Controller
        name="type"
        control={control}
        render={({ field }) => (
          <FormControl size="small" fullWidth sx={{ mt: 1, mb: 1 }}>
            <InputLabel>
              {t('profiles.modals.profileForm.fields.type')}
            </InputLabel>
            <Select
              {...field}
              autoFocus
              label={t('profiles.modals.profileForm.fields.type')}
            >
              <MenuItem value="remote">
                {t('profiles.modals.profileForm.types.remote')}
              </MenuItem>
              <MenuItem value="local">
                {t('profiles.modals.profileForm.types.local')}
              </MenuItem>
            </Select>
          </FormControl>
        )}
      />

      <Controller
        name="name"
        control={control}
        render={({ field }) => (
          <TextField {...text} {...field} label={t('shared.labels.name')} />
        )}
      />

      <Controller
        name="desc"
        control={control}
        render={({ field }) => (
          <TextField
            {...text}
            {...field}
            label={t('profiles.modals.profileForm.fields.description')}
          />
        )}
      />

      {isLocal && openType === 'new' && (
        <FileInput
          onChange={(file, val) => {
            setValue('name', getValues('name') || file.name)
            fileDataRef.current = val
          }}
        />
      )}

      {isRemote && (
        <>
          <Controller
            name="url"
            control={control}
            render={({ field }) => (
              <TextField
                {...text}
                {...field}
                multiline
                label={t('profiles.modals.profileForm.fields.subscriptionUrl')}
              />
            )}
          />

          <Controller
            name="option.user_agent"
            control={control}
            render={({ field }) => (
              <TextField
                {...text}
                {...field}
                placeholder={`clash-verge/v${version}`}
                label={t('profiles.modals.profileForm.fields.userAgent')}
              />
            )}
          />

          <Controller
            name="option.timeout_seconds"
            control={control}
            render={({ field }) => (
              <TextField
                {...text}
                {...field}
                type="number"
                placeholder="60"
                label={t('profiles.modals.profileForm.fields.httpTimeout')}
                slotProps={{
                  input: {
                    endAdornment: (
                      <InputAdornment position="end">
                        {t('shared.units.seconds')}
                      </InputAdornment>
                    ),
                  },
                }}
              />
            )}
          />
          <Controller
            name="option.version_url"
            control={control}
            rules={{
              validate: (value) => {
                if (!value?.trim()) return true
                try {
                  return (
                    ['http:', 'https:'].includes(
                      new URL(value.trim()).protocol,
                    ) ||
                    t('profiles.modals.profileForm.errors.versionUrlInvalid')
                  )
                } catch {
                  return t(
                    'profiles.modals.profileForm.errors.versionUrlInvalid',
                  )
                }
              },
            }}
            render={({ field, fieldState }) => (
              <TextField
                {...text}
                {...field}
                value={field.value ?? ''}
                label={t('profiles.modals.profileForm.fields.versionUrl')}
                helperText={
                  fieldState.error?.message ??
                  t('profiles.modals.profileForm.hints.versionUrl')
                }
                error={Boolean(fieldState.error)}
              />
            )}
          />
          <Controller
            name="option.update_interval_seconds"
            control={control}
            rules={{
              validate: (value) =>
                (Number.isInteger(Number(value)) &&
                  Number(value) >= MIN_UPDATE_INTERVAL &&
                  Number(value) <= MAX_UPDATE_INTERVAL) ||
                t('profiles.modals.profileForm.errors.intervalRange'),
            }}
            render={({ field, fieldState }) => (
              <TextField
                {...text}
                {...field}
                type="number"
                label={t('profiles.modals.profileForm.fields.updateInterval')}
                helperText={
                  fieldState.error?.message ??
                  t('profiles.modals.profileForm.hints.interval')
                }
                error={Boolean(fieldState.error)}
                slotProps={{
                  htmlInput: {
                    min: MIN_UPDATE_INTERVAL,
                    max: MAX_UPDATE_INTERVAL,
                    step: 1,
                  },
                  input: {
                    endAdornment: (
                      <InputAdornment position="end">
                        {t('shared.units.seconds')}
                      </InputAdornment>
                    ),
                  },
                }}
              />
            )}
          />
          <Controller
            name="option.with_proxy"
            control={control}
            render={({ field }) => (
              <StyledBox>
                <InputLabel>
                  {t('profiles.modals.profileForm.fields.useSystemProxy')}
                </InputLabel>
                <Switch
                  checked={field.value!}
                  {...field}
                  onChange={(_, checked) => {
                    field.onChange(checked)
                    if (checked) setValue('option.self_proxy', false)
                  }}
                  color="primary"
                />
              </StyledBox>
            )}
          />

          <Controller
            name="option.self_proxy"
            control={control}
            render={({ field }) => (
              <StyledBox>
                <InputLabel>
                  {t('profiles.modals.profileForm.fields.useClashProxy')}
                </InputLabel>
                <Switch
                  checked={field.value!}
                  {...field}
                  onChange={(_, checked) => {
                    field.onChange(checked)
                    if (checked) setValue('option.with_proxy', false)
                  }}
                  color="primary"
                />
              </StyledBox>
            )}
          />

          <Controller
            name="option.danger_accept_invalid_certs"
            control={control}
            render={({ field }) => (
              <StyledBox>
                <InputLabel>
                  {t('profiles.modals.profileForm.fields.acceptInvalidCerts')}
                </InputLabel>
                <Switch checked={field.value!} {...field} color="primary" />
              </StyledBox>
            )}
          />

          <Controller
            name="option.allow_auto_update"
            control={control}
            render={({ field }) => (
              <StyledBox>
                <InputLabel>
                  {t('profiles.modals.profileForm.fields.allowAutoUpdate')}
                </InputLabel>
                <Switch
                  checked={field.value ?? true}
                  {...field}
                  color="primary"
                />
              </StyledBox>
            )}
          />
        </>
      )}
    </BaseDialog>
  )
}

const StyledBox = styled(Box)(() => ({
  margin: '8px 0 8px 8px',
  display: 'flex',
  alignItems: 'center',
  justifyContent: 'space-between',
}))
