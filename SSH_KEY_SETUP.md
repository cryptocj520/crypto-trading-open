# SSH 密钥配置步骤

## ✅ 已完成的步骤

1. ✅ SSH 密钥已生成：`~/.ssh/id_ed25519`
2. ✅ 密钥权限已设置正确
3. ✅ SSH agent 已启动并添加密钥
4. ✅ 远程仓库 URL 已更改为 SSH：`git@github.com:siran-wen/crypto-trading-open.git`
5. ✅ GitHub 主机密钥已添加到 known_hosts

## 📋 您的 SSH 公钥

请复制以下公钥内容：

```
ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIPgePSOeNDuBfvpWhCvperWjzhVQulbyFcIXbMDtf0RF github-ssh-key
```

## 🔧 下一步：将公钥添加到 GitHub

### 方法 1：通过网页添加（推荐）

1. **访问 GitHub SSH 设置页面**：
   ```
   https://github.com/settings/keys
   ```
   或：
   - 登录 GitHub
   - 点击右上角头像 → **Settings**
   - 左侧菜单选择 **SSH and GPG keys**
   - 点击 **New SSH key** 按钮

2. **填写信息**：
   - **Title**: `MacBook Pro` 或您的设备名称
   - **Key type**: `Authentication Key`（默认）
   - **Key**: 粘贴上面的公钥内容（完整的一行）

3. **点击 "Add SSH key"**

4. **验证**：
   返回终端，运行：
   ```bash
   ssh -T git@github.com
   ```
   如果看到 `Hi siran-wen! You've successfully authenticated...` 说明成功！

### 方法 2：通过命令行添加（需要 GitHub CLI）

```bash
# 安装 GitHub CLI（如果未安装）
brew install gh

# 登录
gh auth login

# 添加 SSH 密钥
gh ssh-key add ~/.ssh/id_ed25519.pub --title "MacBook Pro"
```

## ✅ 验证配置

添加公钥后，运行以下命令验证：

```bash
# 测试 SSH 连接
ssh -T git@github.com

# 应该看到类似输出：
# Hi siran-wen! You've successfully authenticated, but GitHub does not provide shell access.
```

## 🚀 开始使用

配置完成后，就可以直接 push 了：

```bash
git push origin main
```

不再需要输入用户名和密码！

## 📝 注意事项

1. **私钥安全**：`~/.ssh/id_ed25519` 是私钥，**绝对不能**分享或提交到 Git
2. **公钥可以分享**：`~/.ssh/id_ed25519.pub` 是公钥，可以安全地添加到 GitHub
3. **多个设备**：如果有多台设备，每台设备都需要生成独立的 SSH 密钥并添加到 GitHub

## 🔍 故障排查

如果连接失败，检查：

```bash
# 检查 SSH 密钥是否存在
ls -la ~/.ssh/id_ed25519*

# 检查 SSH agent
ssh-add -l

# 测试详细连接信息
ssh -vT git@github.com
```

